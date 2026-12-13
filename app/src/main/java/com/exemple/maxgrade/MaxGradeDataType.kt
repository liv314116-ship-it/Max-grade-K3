package com.exemple.maxgrade

import io.hammerhead.karooext.extension.DataTypeImpl
import io.hammerhead.karooext.internal.Emitter
import io.hammerhead.karooext.models.DataPoint
import io.hammerhead.karooext.models.StreamState
import kotlinx.coroutines.*

class MaxGradeDataType(extension: String, private val getPeak: () -> Double) :
    DataTypeImpl(extension, "max_grade") {

    override fun startStream(emitter: Emitter<StreamState>) {
        val job = CoroutineScope(Dispatchers.Default).launch {
            while (isActive) {
                val point = DataPoint(dataTypeId, mapOf("SINGLE" to getPeak()))
                emitter.onNext(StreamState.Streaming(point))
                delay(1000L)
            }
        }
        emitter.setCancellable { job.cancel() }
    }
}
