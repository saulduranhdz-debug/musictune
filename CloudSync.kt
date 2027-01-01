package com.github.musicyou.cloud

import android.content.Context
import android.util.Log
import com.github.musicyou.database
import com.github.musicyou.enums.AlbumSortBy
import com.github.musicyou.enums.ArtistSortBy
import com.github.musicyou.enums.SortOrder
import com.github.musicyou.models.Album
import com.github.musicyou.models.Artist
import com.github.musicyou.models.FollowedPodcast
import com.github.musicyou.models.Playlist
import com.github.musicyou.models.Song
import com.github.musicyou.models.SongPlaylistMap
import com.github.musicyou.podcasts.PodcastAlerts
import com.github.musicyou.utils.Taste
import com.google.android.gms.tasks.Task
import com.google.firebase.auth.FirebaseAuth
import com.google.firebase.firestore.FirebaseFirestore
import com.google.firebase.firestore.FirebaseFirestoreSettings
import com.google.firebase.firestore.PersistentCacheSettings
import com.google.firebase.firestore.SetOptions
import com.google.firebase.firestore.Source
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.collectLatest
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flatMapLatest
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.launch
import kotlinx.coroutines.tasks.await
import java.security.MessageDigest

// Un solo documento por usuario: users/{uid}
object CloudSync {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private var job: Job? = null
    private var uid: String? = null

    // Hasta que la mezcla salga bien no se sube nada (evita pisar la nube con un teléfono vacío)
    @Volatile
    private var ready = false
    private lateinit var app: Context

    private val firestore by lazy {
        FirebaseFirestore.getInstance().apply {
            firestoreSettings = FirebaseFirestoreSettings.Builder()
                .setLocalCacheSettings(PersistentCacheSettings.newBuilder().build())
                .build()
        }
    }

    private fun progressPrefs() = app.getSharedPreferences("progreso_podcasts", Context.MODE_PRIVATE)
    private fun document(user: String) = firestore.collection("users").document(user)

    fun start(context: Context) {
        app = context.applicationContext
        FirebaseAuth.getInstance().addAuthStateListener { auth ->
            val user = auth.currentUser?.uid
            if (user == uid) return@addAuthStateListener
            uid = user
            ready = false
            job?.cancel()
            if (user != null) job = scope.launch { run(user) }
        }
    }

    private suspend fun run(user: String) {
        var wait = 15_000L
        while (!ready) {
            try {
                merge(document(user).get().await().data.orEmpty())
                ready = true
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                Log.w("CloudSync", "No se pudo sincronizar", e)
                delay(wait)
                wait = minOf(wait * 2, 600_000L)
            }
        }
        pushPodcasts()
        pushTaste()
        watchLibrary(user)
    }

    // Antes de cerrar sesión: sube lo pendiente y detiene la sincronización, para que
    // el borrado local nunca llegue a la nube. false = no se pudo respaldar (no borrar)
    suspend fun closeSession(online: Boolean): Boolean {
        val user = uid ?: return true
        job?.cancelAndJoin()
        val saved = runCatching {
            if (online) withTimeout(20_000) {
                val data = document(user).get(Source.SERVER).await().data.orEmpty()
                // Repetir la mezcla completa revivería los favoritos que se quitaron aquí
                if (ready) syncFollows(data["follows"] as? Map<*, *>) else {
                    merge(data)
                    ready = true
                }
                pushAll(user).forEach { it.await() }
                firestore.waitForPendingWrites().await()
            }
            // Sin internet Firestore deja la escritura en cola para esta cuenta
            else if (ready) pushAll(user)
            Unit
        }.onFailure { Log.w("CloudSync", "No se pudo respaldar", it) }.isSuccess

        if (saved) ready = false else resume()
        return saved
    }

    // Reanuda si el cierre de sesión no llegó a completarse
    fun resume() {
        val user = uid ?: return
        job?.cancel()
        ready = false
        job = scope.launch { run(user) }
    }

    private suspend fun pushAll(user: String): List<Task<Void>> = listOfNotNull(
        uploadLibrary(user, library().first()), pushPodcasts(), pushTaste()
    )

    // Subida de favoritos y listas cuando cambian, agrupando los cambios
    private suspend fun watchLibrary(user: String) {
        library().collectLatest { data ->
            delay(5000)
            uploadLibrary(user, data)
        }
    }

    @OptIn(ExperimentalCoroutinesApi::class)
    private fun library(): Flow<Map<String, Any>> {
        val playlists = database.playlistPreviewsByDateAddedAsc().flatMapLatest { previews ->
            if (previews.isEmpty()) flowOf(emptyList<Pair<Playlist?, List<Song>>>()) else combine(previews.map { preview ->
                database.playlist(preview.id).flatMapLatest { playlist ->
                    database.playlistSongs(preview.id).map { songs -> playlist to songs }
                }
            }) { it.toList() }
        }
        return combine(
            database.favorites(),
            playlists,
            database.artists(ArtistSortBy.DateAdded, SortOrder.Ascending),
            database.albums(AlbumSortBy.DateAdded, SortOrder.Ascending)
        ) { favorites, lists, artists, albums ->
            mapOf(
                "favorites" to favorites.filterNot { it.id.startsWith("local:") }.map(::encode),
                "playlists" to lists.mapNotNull { (playlist, songs) ->
                    playlist?.let {
                        mapOf(
                            "name" to it.name,
                            "browseId" to it.browseId,
                            "songs" to songs.filterNot { s -> s.id.startsWith("local:") }.map(::encode)
                        )
                    }
                },
                "artists" to artists.map {
                    mapOf("id" to it.id, "n" to it.name, "th" to it.thumbnailUrl, "at" to it.bookmarkedAt)
                },
                "albums" to albums.map {
                    mapOf(
                        "id" to it.id, "t" to it.title, "th" to it.thumbnailUrl,
                        "y" to it.year, "a" to it.authorsText, "at" to it.bookmarkedAt
                    )
                }
            )
        }
    }

    private fun uploadLibrary(user: String, data: Map<String, Any>): Task<Void>? {
        val prefs = app.getSharedPreferences("nube", Context.MODE_PRIVATE)
        val hash = data.hashCode()
        if (prefs.getInt(user, 0) == hash) return null
        return document(user).set(data, SetOptions.mergeFields("favorites", "playlists", "artists", "albums"))
            .addOnSuccessListener { prefs.edit().putInt(user, hash).apply() }
    }

    // Mapa de gustos
    fun pushTaste(): Task<Void>? {
        val user = uid ?: return null
        if (!ready) return null
        val list = Taste.recent(app)
        if (list.isEmpty()) return null
        return document(user).set(mapOf("tastes" to list), SetOptions.mergeFields("tastes"))
    }

    private fun encode(song: Song) = mapOf(
        "id" to song.id, "t" to song.title, "a" to song.artistsText,
        "d" to song.durationText, "th" to song.thumbnailUrl, "at" to song.likedAt
    )

    private fun decode(value: Any?): Song? {
        val map = value as? Map<*, *> ?: return null
        return Song(
            id = map["id"] as? String ?: return null,
            title = map["t"] as? String ?: return null,
            artistsText = map["a"] as? String,
            durationText = map["d"] as? String,
            thumbnailUrl = map["th"] as? String,
            likedAt = (map["at"] as? Number)?.toLong()
        )
    }

    // Unión de nube y teléfono: solo agrega, nunca borra
    private suspend fun merge(data: Map<String, Any?>) {
        (data["favorites"] as? List<*>).orEmpty().mapNotNull(::decode).forEach { song ->
            val at = song.likedAt ?: System.currentTimeMillis()
            if (database.insert(song.copy(likedAt = at)) == -1L &&
                database.likedAt(song.id).first() == null
            ) database.like(song.id, at)
        }

        val local = database.playlistPreviewsByDateAddedAsc().first()
        (data["playlists"] as? List<*>).orEmpty().forEach { value ->
            val map = value as? Map<*, *> ?: return@forEach
            val name = map["name"] as? String ?: return@forEach
            val id = local.firstOrNull { it.name == name }?.id
                ?: database.insert(Playlist(name = name, browseId = map["browseId"] as? String))
            val present = database.playlistSongs(id).first().map { it.id }.toMutableSet()
            var position = present.size
            (map["songs"] as? List<*>).orEmpty().mapNotNull(::decode).forEach { song ->
                database.insert(song.copy(likedAt = null))
                if (present.add(song.id)) database.insert(SongPlaylistMap(song.id, id, position++))
            }
        }

        (data["artists"] as? List<*>).orEmpty().forEach { value ->
            val map = value as? Map<*, *> ?: return@forEach
            val id = map["id"] as? String ?: return@forEach
            val at = (map["at"] as? Number)?.toLong() ?: return@forEach
            val current = database.artist(id).first()
            if (current?.bookmarkedAt != null) return@forEach
            database.upsert(
                current?.copy(bookmarkedAt = at)
                    ?: Artist(id, map["n"] as? String, map["th"] as? String, bookmarkedAt = at)
            )
        }

        (data["albums"] as? List<*>).orEmpty().forEach { value ->
            val map = value as? Map<*, *> ?: return@forEach
            val id = map["id"] as? String ?: return@forEach
            val at = (map["at"] as? Number)?.toLong() ?: return@forEach
            val current = database.album(id).first()
            if (current?.bookmarkedAt != null) return@forEach
            database.upsert(
                current?.copy(bookmarkedAt = at) ?: Album(
                    id = id, title = map["t"] as? String, thumbnailUrl = map["th"] as? String,
                    year = map["y"] as? String, authorsText = map["a"] as? String, bookmarkedAt = at
                ),
                emptyList()
            )
        }

        Taste.merge(app, (data["tastes"] as? List<*>).orEmpty().filterIsInstance<String>())

        val prefs = progressPrefs()
        val editor = prefs.edit()
        (data["podcasts"] as? List<*>).orEmpty().forEach { value ->
            val map = value as? Map<*, *> ?: return@forEach
            val id = map["id"] as? String ?: return@forEach
            val position = (map["pos"] as? Number)?.toLong() ?: return@forEach
            val at = (map["at"] as? Number)?.toLong() ?: 0L
            if (at > read(prefs.getString(id, null)).second) editor.putString(id, "$position|$at")
        }
        editor.apply()

        syncFollows(data["follows"] as? Map<*, *>)
    }

    // Pódcasts seguidos: por cada uno gana el cambio más reciente (seguir o dejar de seguir)
    private fun syncFollows(cloud: Map<*, *>?) {
        val remote = cloud?.values.orEmpty().mapNotNull { it as? Map<*, *> }
            .mapNotNull { map -> (map["feed"] as? String)?.let { it to map } }
            .toMap()
        val local = database.followedPodcasts().associateBy { it.podcastId }
        val removed = removedPrefs()

        (remote.keys + local.keys + removed.all.keys).forEach { feed ->
            val follow = local[feed]
            val removedAt = removed.getLong(feed, 0)
            val localAt = maxOf(follow?.followedAt ?: 0, removedAt)
            val map = remote[feed]
            val remoteAt = (map?.get("at") as? Number)?.toLong() ?: 0

            if (map != null && remoteAt > localAt) {
                if (map["removed"] == true) {
                    database.unfollowPodcast(feed)
                    removed.edit().putLong(feed, remoteAt).apply()
                } else {
                    removed.edit().remove(feed).apply()
                    if (follow == null) PodcastAlerts.restore(
                        FollowedPodcast(
                            podcastId = feed,
                            podcastName = map["name"] as? String ?: "",
                            imageUrl = map["image"] as? String ?: "",
                            sourceId = "rss",
                            lastKnownEpisodeId = "",
                            followedAt = remoteAt
                        )
                    )
                }
            } else if (localAt > remoteAt) {
                // El cambio se hizo en este teléfono sin sesión o sin haber sincronizado
                if (follow != null && follow.followedAt > removedAt) upload(follow)
                else uploadRemoval(feed, removedAt)
            }
        }
    }

    private fun removedPrefs() = app.getSharedPreferences("podcasts_quitados", Context.MODE_PRIVATE)

    fun followed(podcast: FollowedPodcast) {
        removedPrefs().edit().remove(podcast.podcastId).apply()
        if (ready) upload(podcast)
    }

    fun unfollowed(feed: String) {
        val at = System.currentTimeMillis()
        removedPrefs().edit().putLong(feed, at).apply()
        if (ready) uploadRemoval(feed, at)
    }

    private fun upload(podcast: FollowedPodcast) = writeFollow(
        podcast.podcastId,
        mapOf(
            "feed" to podcast.podcastId, "name" to podcast.podcastName, "image" to podcast.imageUrl,
            "at" to podcast.followedAt, "removed" to false
        )
    )

    private fun uploadRemoval(feed: String, at: Long) =
        writeFollow(feed, mapOf("feed" to feed, "at" to at, "removed" to true))

    // Cada pódcast es una entrada aparte: escribir una no toca las demás
    private fun writeFollow(feed: String, value: Map<String, Any>) {
        val user = uid ?: return
        val key = MessageDigest.getInstance("SHA-1").digest(feed.toByteArray())
            .joinToString("") { "%02x".format(it) }
        document(user).set(mapOf("follows" to mapOf(key to value)), SetOptions.merge())
    }

    private fun read(value: String?) =
        (value?.substringBefore('|')?.toLongOrNull() ?: 0L) to
                (value?.substringAfter('|')?.toLongOrNull() ?: 0L)

    // Progreso de podcasts: en el teléfono siempre; a la nube solo con pushPodcasts
    fun saveProgress(id: String?, position: Long) {
        if (id?.startsWith("podcast:") != true || position < 5000) return
        progressPrefs().edit().putString(id, "$position|${System.currentTimeMillis()}").apply()
    }

    fun progress(id: String) = read(progressPrefs().getString(id, null)).first

    fun pushPodcasts(): Task<Void>? {
        val user = uid ?: return null
        if (!ready) return null
        val list = progressPrefs().all.entries
            .map { it.key to read(it.value as? String) }
            .sortedByDescending { it.second.second }
            .take(100)
            .map { (id, p) -> mapOf("id" to id, "pos" to p.first, "at" to p.second) }
        if (list.isEmpty()) return null
        return document(user).set(mapOf("podcasts" to list), SetOptions.mergeFields("podcasts"))
    }
}
