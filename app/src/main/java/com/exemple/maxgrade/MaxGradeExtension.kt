package com.exemple.maxgrade

import io.hammerhead.karooext.KarooSystemService
import io.hammerhead.karooext.extension.KarooExtension
import io.hammerhead.karooext.models.*

class MaxGradeExtension : KarooExtension("max_grade_ext", "1.0") {
    private lateinit var karooSystem: KarooSystemService
    private var peakGrade = 0.0

    override val types by lazy { listOf(MaxGradeDataType(extension) { peakGrade }) }

    override fun onCreate() {
        super.onCreate()
        karooSystem = KarooSystemService(this)
        karooSystem.connect { connected ->
            if (connected) observeGradeAndRide()
        }
    }

    private fun observeGradeAndRide() {
        karooSystem.addConsumer<OnStreamState>(OnStreamState.StartStreaming(DataType.Type.ELEVATION_GRADE)) { event ->
            val state = event.state as? StreamState.Streaming ?: return@addConsumer
            val current = state.dataPoint.singleValue ?: return@addConsumer
            if (current in -45.0..45.0 && current > peakGrade) peakGrade = current
        }
        karooSystem.addConsumer<RideState> { state ->
            if (state is RideState.Idle) peakGrade = 0.0
        }
    }

    override fun onDestroy() {
        karooSystem.disconnect()
        super.onDestroy()
    }
}
