package com.github.musicyou.cloud

import android.content.Context
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.setValue
import com.github.musicyou.database
import com.github.musicyou.download.UserDownloads
import com.github.musicyou.podcasts.PodcastAlerts
import com.github.musicyou.service.PlayerService
import com.github.musicyou.ui.screens.home.resetHidden
import com.github.musicyou.ui.screens.player.PlayerRequests
import com.github.musicyou.utils.preferences
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext

// Borra todo lo del usuario. Los ajustes (archivo "preferences") se conservan
object LocalData {
    // Cambia en cada borrado: las pantallas que guardan copias en memoria se recargan
    var epoch by mutableIntStateOf(0)
        private set

    private val userFiles = listOf(
        "progreso_podcasts", "podcasts_quitados", "nube", "escuchado",
        "identificadas", "gustos", "inicio_ocultas", "descargas"
    )

    suspend fun wipe(context: Context, binder: PlayerService.Binder?) {
        withContext(Dispatchers.Main) {
            binder?.stopRadio()
            binder?.player?.clearMediaItems()
            PlayerRequests.hide = true
        }
        UserDownloads.removeAll()
        withContext(Dispatchers.IO) {
            database.wipeUserData()
            userFiles.forEach {
                context.getSharedPreferences(it, Context.MODE_PRIVATE).edit().clear().commit()
            }
            context.preferences.edit().remove("mtLastId").remove("mtLastPosition").commit()
        }
        withContext(Dispatchers.Main) {
            resetHidden()
            PodcastAlerts.pendingShow = null
            epoch++
        }
    }
}
