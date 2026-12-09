package com.music.bitchord.data.sources

import com.music.bitchord.data.model.Song
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.OkHttpClient
import okhttp3.Request
import java.io.IOException

@Serializable
private data class ScV2SearchResponse(
    val collection: List<ScV2Track> = emptyList(),
)

@Serializable
private data class ScV2Track(
    val id: Long,
    val title: String = "",
    val duration: Long = 0L, // milliseconds
    val streamable: Boolean = true,
    val policy: String? = null, // "ALLOW", "SNIP", "BLOCK"
    @SerialName("artwork_url") val artworkUrl: String? = null,
    val user: ScV2User = ScV2User(),
    val media: ScV2Media? = null,
)

@Serializable
private data class ScV2User(
    val username: String = "Unknown Artist",
    @SerialName("avatar_url") val avatarUrl: String? = null,
)

@Serializable
private data class ScV2Media(
    val transcodings: List<ScV2Transcoding> = emptyList(),
)

@Serializable
private data class ScV2Transcoding(
    val url: String,
    val preset: String? = null,
    val snipped: Boolean = false,
    val format: ScV2Format = ScV2Format(),
)

@Serializable
private data class ScV2Format(
    val protocol: String = "", // "progressive" or "hls"
    @SerialName("mime_type") val mimeType: String = "",
)

@Serializable
private data class ScV2StreamUrlResponse(
    val url: String? = null,
)

/**
 * SoundCloud source backing BitChord's default catalogue without requiring
 * an official API key or Artist Pro subscription.
 *
 * Automatically extracts and caches SoundCloud's public web `client_id` from
 * `soundcloud.com` JS bundles, and refreshes it automatically if SoundCloud
 * rotates the key (HTTP 401/403).
 */
class SoundCloudSource(
    override val config: SourceConfig,
    private val httpClient: OkHttpClient = OkHttpClient(),
) : MusicSource, SourceRegistry.ConfigBacked {

    override val configId: String get() = config.id
    override val kind: SourceKind get() = SourceKind.SOUNDCLOUD
    override val displayName: String get() = config.label.ifBlank { SourceKind.SOUNDCLOUD.label }

    private val json = Json { ignoreUnknownKeys = true }
    private val clientIdMutex = Mutex()

    @Volatile private var cachedClientId: String? = null

    private companion object {
        const val USER_AGENT =
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 " +
                "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"

        val SCRIPT_URL_REGEX = Regex("""https://a-v2\.sndcdn\.com/assets/[^"'\s]+\.js""")
        val CLIENT_ID_REGEX = Regex("""client_id["']?\s*[:=]\s*["']([a-zA-Z0-9]{20,40})["']""")
    }

    /**
     * Returns a cached public web `client_id`, or scrapes a fresh one from
     * `https://soundcloud.com` JS assets.
     */
    private suspend fun getClientId(forceRefresh: Boolean = false): String =
        clientIdMutex.withLock {
            if (!forceRefresh) {
                cachedClientId?.let { return it }
            }

            withContext(Dispatchers.IO) {
                val homeReq = Request.Builder()
                    .url("https://soundcloud.com")
                    .header("User-Agent", USER_AGENT)
                    .get()
                    .build()

                val html = httpClient.newCall(homeReq).execute().use { res ->
                    if (!res.isSuccessful) {
                        throw IOException("Failed to load soundcloud.com: HTTP ${res.code}")
                    }
                    res.body?.string().orEmpty()
                }

                // SoundCloud usually places the client_id in one of the last asset bundles.
                val scriptUrls = SCRIPT_URL_REGEX.findAll(html)
                    .map { it.value }
                    .distinct()
                    .toList()
                    .asReversed()

                for (scriptUrl in scriptUrls) {
                    val jsReq = Request.Builder()
                        .url(scriptUrl)
                        .header("User-Agent", USER_AGENT)
                        .get()
                        .build()

                    val found = runCatching {
                        httpClient.newCall(jsReq).execute().use { res ->
                            if (!res.isSuccessful) return@use null
                            val body = res.body?.string().orEmpty()
                            CLIENT_ID_REGEX.find(body)?.groupValues?.getOrNull(1)
                        }
                    }.getOrNull()

                    if (!found.isNullOrBlank()) {
                        cachedClientId = found
                        return@withContext found
                    }
                }

                throw IOException("Could not extract SoundCloud client_id from web assets")
            }
        }

    /**
     * Executes an `api-v2.soundcloud.com` GET request with automatic 1-time
     * `client_id` refresh on HTTP 401/403.
     */
    private suspend fun apiGet(
        urlBuilder: (clientId: String) -> String,
    ): String? = withContext(Dispatchers.IO) {
        var clientId = getClientId(forceRefresh = false)
        repeat(2) { attempt ->
            val req = Request.Builder()
                .url(urlBuilder(clientId))
                .header("User-Agent", USER_AGENT)
                .header("Accept", "application/json")
                .get()
                .build()

            httpClient.newCall(req).execute().use { res ->
                if (res.isSuccessful) {
                    return@withContext res.body?.string()
                }
                if ((res.code == 401 || res.code == 403) && attempt == 0) {
                    clientId = getClientId(forceRefresh = true)
                } else {
                    return@withContext null
                }
            }
        }
        null
    }

    override suspend fun health(): SourceHealth = withContext(Dispatchers.IO) {
        runCatching { getClientId(forceRefresh = false) }
            .fold(
                onSuccess = { SourceHealth.Ok("Connected to SoundCloud") },
                onFailure = { err -> SourceHealth.Unreachable(err.message ?: "SoundCloud unreachable") },
            )
    }

    override suspend fun search(
        query: String,
        limit: Int,
        waitForAll: Boolean,
        request: StreamRequest?,
        target: TrackMatcher.Target?,
    ): List<Song> = withContext(Dispatchers.IO) {
        val body = apiGet { clientId ->
            "https://api-v2.soundcloud.com/search/tracks".toHttpUrl().newBuilder()
                .addQueryParameter("q", query)
                .addQueryParameter("limit", limit.coerceIn(1, 50).toString())
                .addQueryParameter("client_id", clientId)
                .build()
                .toString()
        } ?: return@withContext emptyList()

        val parsed = runCatching { json.decodeFromString<ScV2SearchResponse>(body) }
            .getOrNull()
            ?: return@withContext emptyList()

        parsed.collection
            .filter { it.streamable && it.policy != "BLOCK" }
            .take(limit)
            .map { track ->
                val artwork = (track.artworkUrl ?: track.user.avatarUrl)
                    ?.replace("-large.", "-t500x500.")
                    .orEmpty()

                Song(
                    videoId = SourceRegistry.trackKey(configId, track.id.toString()),
                    title = track.title,
                    artist = track.user.username,
                    thumbnailUrl = artwork,
                    durationSeconds = (track.duration / 1000L).toInt(),
                )
            }
    }

    override suspend fun stream(trackId: String, request: StreamRequest): SourceStream? =
        withContext(Dispatchers.IO) {
            val trackBody = apiGet { clientId ->
                "https://api-v2.soundcloud.com/tracks/$trackId".toHttpUrl().newBuilder()
                    .addQueryParameter("client_id", clientId)
                    .build()
                    .toString()
            } ?: return@withContext null

            val track = runCatching { json.decodeFromString<ScV2Track>(trackBody) }
                .getOrNull()
                ?: return@withContext null

            val transcodings = track.media?.transcodings.orEmpty()
                .filterNot { it.snipped }
                .ifEmpty { track.media?.transcodings.orEmpty() }

            if (transcodings.isEmpty()) return@withContext null

            val chosen = when (request) {
                is StreamRequest.Capped -> {
                    if (request.maxKbps < 128) {
                        transcodings.firstOrNull { it.format.mimeType.contains("ogg", ignoreCase = true) }
                            ?: transcodings.firstOrNull { it.format.protocol == "progressive" }
                            ?: transcodings.first()
                    } else {
                        transcodings.firstOrNull { it.format.protocol == "progressive" }
                            ?: transcodings.firstOrNull { it.format.protocol == "hls" }
                            ?: transcodings.first()
                    }
                }
                else -> {
                    // Prefer progressive MP3 for broadest ExoPlayer/direct-stream compatibility,
                    // falling back to HLS (Opus/AAC/MP3).
                    transcodings.firstOrNull { it.format.protocol == "progressive" }
                        ?: transcodings.firstOrNull { it.format.protocol == "hls" }
                        ?: transcodings.first()
                }
            }

            val streamBody = apiGet { clientId ->
                chosen.url.toHttpUrl().newBuilder()
                    .addQueryParameter("client_id", clientId)
                    .build()
                    .toString()
            } ?: return@withContext null

            val finalUrl = runCatching { json.decodeFromString<ScV2StreamUrlResponse>(streamBody).url }
                .getOrNull()
                ?: return@withContext null

            val codec = when {
                chosen.format.mimeType.contains("ogg", ignoreCase = true) -> "opus"
                chosen.format.mimeType.contains("aac", ignoreCase = true) -> "aac"
                else -> "mp3"
            }

            SourceStream(
                url = finalUrl,
                format = StreamFormat(codec = codec),
                headers = mapOf("User-Agent" to USER_AGENT),
                belowRequest = request is StreamRequest.Lossless,
                durationSec = (track.duration / 1000L).toInt().takeIf { it > 0 },
            )
        }
}
