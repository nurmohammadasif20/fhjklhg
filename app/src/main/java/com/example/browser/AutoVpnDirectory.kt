package com.example.browser

import android.content.Context
import android.util.Base64
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import org.json.JSONArray
import org.json.JSONObject
import java.net.HttpURLConnection
import java.net.InetSocketAddress
import java.net.Socket
import java.net.URL
import java.nio.charset.StandardCharsets

data class VpnServerNode(
    val ip: String,
    val port: Int,
    val proto: String,
    val hostName: String,
    val countryName: String,
    val countryCode: String,
    val pingMs: Long,
    val speedBps: Long,
    val score: Long,
    val ovpnConfig: String,
    val timezone: String,
    val lat: Double?,
    val lon: Double?
) {
    val flagEmoji: String
        get() = vpnCountryCodeToFlag(countryCode)

    val countryDisplay: String
        get() = when {
            countryName.isNotBlank() && flagEmoji.isNotBlank() -> "$flagEmoji $countryName"
            countryName.isNotBlank() -> countryName
            countryCode.isNotBlank() && flagEmoji.isNotBlank() -> "$flagEmoji ${countryCode.uppercase()}"
            else -> "Global"
        }

    val shortCountryDisplay: String
        get() = when {
            countryCode.isNotBlank() && flagEmoji.isNotBlank() -> "$flagEmoji ${countryCode.uppercase()}"
            countryCode.isNotBlank() -> countryCode.uppercase()
            countryName.isNotBlank() -> countryName.take(8)
            else -> "VPN"
        }

    val speedMbpsLabel: String
        get() = if (speedBps > 0L) {
            val mbps = speedBps / 1_000_000.0
            if (mbps >= 10.0) "${mbps.toInt()} Mbps" else String.format(java.util.Locale.US, "%.1f Mbps", mbps)
        } else {
            ""
        }

    val uniqueKey: String
        get() = "${proto.lowercase()}:$ip:$port"
}

data class VpnCountrySummary(
    val countryCode: String,
    val countryName: String,
    val flagEmoji: String,
    val serverCount: Int,
    val bestPingMs: Long
)

sealed interface AutoVpnState {
    data object Off : AutoVpnState
    data class Connecting(
        val server: VpnServerNode?,
        val statusText: String = "Connecting VPN..."
    ) : AutoVpnState
    data class Connected(
        val server: VpnServerNode,
        val downBytes: Long = 0L,
        val upBytes: Long = 0L,
        val downSpeedBps: Long = 0L,
        val upSpeedBps: Long = 0L
    ) : AutoVpnState
    data class Error(val message: String) : AutoVpnState
}

internal fun vpnCountryCodeToFlag(code: String): String {
    val upper = code.trim().uppercase()
    if (upper.length != 2 || !upper[0].isLetter() || !upper[1].isLetter()) return ""
    val first = Character.toChars(0x1F1E6 + (upper[0].code - 'A'.code))
    val second = Character.toChars(0x1F1E6 + (upper[1].code - 'A'.code))
    return String(first) + String(second)
}

internal object AutoVpnDirectory {

    private const val PREFS_NAME = "auto_vpn_prefs"
    private const val KEY_CACHE_JSON = "vpn_gate_cache_v1"
    private const val KEY_CACHE_AT_MS = "vpn_gate_cache_at_ms"
    private const val CACHE_TTL_MS = 30 * 60 * 1000L

    private val DIRECTORY_URLS = listOf(
        "https://www.vpngate.net/api/iphone/",
        "http://www.vpngate.net/api/iphone/"
    )

    private data class CountryGeoMeta(
        val timezone: String,
        val lat: Double,
        val lon: Double
    )

    private val COUNTRY_GEO = mapOf(
        "US" to CountryGeoMeta("America/New_York", 40.7128, -74.0060),
        "CA" to CountryGeoMeta("America/Toronto", 43.6532, -79.3832),
        "GB" to CountryGeoMeta("Europe/London", 51.5074, -0.1278),
        "UK" to CountryGeoMeta("Europe/London", 51.5074, -0.1278),
        "DE" to CountryGeoMeta("Europe/Berlin", 52.5200, 13.4050),
        "FR" to CountryGeoMeta("Europe/Paris", 48.8566, 2.3522),
        "NL" to CountryGeoMeta("Europe/Amsterdam", 52.3676, 4.9041),
        "CH" to CountryGeoMeta("Europe/Zurich", 47.3769, 8.5417),
        "SE" to CountryGeoMeta("Europe/Stockholm", 59.3293, 18.0686),
        "NO" to CountryGeoMeta("Europe/Oslo", 59.9139, 10.7522),
        "FI" to CountryGeoMeta("Europe/Helsinki", 60.1699, 24.9384),
        "PL" to CountryGeoMeta("Europe/Warsaw", 52.2297, 21.0122),
        "IT" to CountryGeoMeta("Europe/Rome", 41.9028, 12.4964),
        "ES" to CountryGeoMeta("Europe/Madrid", 40.4168, -3.7038),
        "RU" to CountryGeoMeta("Europe/Moscow", 55.7558, 37.6173),
        "TR" to CountryGeoMeta("Europe/Istanbul", 41.0082, 28.9784),
        "JP" to CountryGeoMeta("Asia/Tokyo", 35.6762, 139.6503),
        "KR" to CountryGeoMeta("Asia/Seoul", 37.5665, 126.9780),
        "SG" to CountryGeoMeta("Asia/Singapore", 1.3521, 103.8198),
        "HK" to CountryGeoMeta("Asia/Hong_Kong", 22.3193, 114.1694),
        "TW" to CountryGeoMeta("Asia/Taipei", 25.0330, 121.5654),
        "TH" to CountryGeoMeta("Asia/Bangkok", 13.7563, 100.5018),
        "VN" to CountryGeoMeta("Asia/Ho_Chi_Minh", 10.8231, 106.6297),
        "ID" to CountryGeoMeta("Asia/Jakarta", -6.2088, 106.8456),
        "MY" to CountryGeoMeta("Asia/Kuala_Lumpur", 3.1390, 101.6869),
        "PH" to CountryGeoMeta("Asia/Manila", 14.5995, 120.9842),
        "IN" to CountryGeoMeta("Asia/Kolkata", 19.0760, 72.8777),
        "AE" to CountryGeoMeta("Asia/Dubai", 25.2048, 55.2708),
        "AU" to CountryGeoMeta("Australia/Sydney", -33.8688, 151.2093),
        "BR" to CountryGeoMeta("America/Sao_Paulo", -23.5505, -46.6333),
        "MX" to CountryGeoMeta("America/Mexico_City", 19.4326, -99.1332)
    )

    fun loadCachedServers(context: Context): List<VpnServerNode> {
        val prefs = context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
        val savedAt = prefs.getLong(KEY_CACHE_AT_MS, 0L)
        if (System.currentTimeMillis() - savedAt > CACHE_TTL_MS) return emptyList()
        val raw = prefs.getString(KEY_CACHE_JSON, "").orEmpty()
        if (raw.isBlank()) return emptyList()
        return runCatching {
            val arr = JSONArray(raw)
            val list = ArrayList<VpnServerNode>(arr.length())
            for (i in 0 until arr.length()) {
                val obj = arr.getJSONObject(i)
                val ip = obj.optString("ip")
                val port = obj.optInt("port", 0)
                val ovpn = obj.optString("ovpn")
                if (ip.isBlank() || port !in 1..65535 || ovpn.isBlank()) continue
                list.add(
                    VpnServerNode(
                        ip = ip,
                        port = port,
                        proto = obj.optString("proto", "tcp"),
                        hostName = obj.optString("hostName"),
                        countryName = obj.optString("countryName"),
                        countryCode = obj.optString("countryCode"),
                        pingMs = obj.optLong("pingMs", 80L),
                        speedBps = obj.optLong("speedBps", 0L),
                        score = obj.optLong("score", 0L),
                        ovpnConfig = ovpn,
                        timezone = obj.optString("timezone"),
                        lat = if (obj.has("lat")) obj.optDouble("lat") else null,
                        lon = if (obj.has("lon")) obj.optDouble("lon") else null
                    )
                )
            }
            list
        }.getOrDefault(emptyList())
    }

    fun saveCachedServers(context: Context, servers: List<VpnServerNode>) {
        if (servers.isEmpty()) return
        val capped = interleaveByCountry(servers).take(60)
        val arr = JSONArray()
        capped.forEach { node ->
            val obj = JSONObject()
            obj.put("ip", node.ip)
            obj.put("port", node.port)
            obj.put("proto", node.proto)
            obj.put("hostName", node.hostName)
            obj.put("countryName", node.countryName)
            obj.put("countryCode", node.countryCode)
            obj.put("pingMs", node.pingMs)
            obj.put("speedBps", node.speedBps)
            obj.put("score", node.score)
            obj.put("ovpn", node.ovpnConfig)
            obj.put("timezone", node.timezone)
            node.lat?.let { obj.put("lat", it) }
            node.lon?.let { obj.put("lon", it) }
            arr.put(obj)
        }
        context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
            .edit()
            .putString(KEY_CACHE_JSON, arr.toString())
            .putLong(KEY_CACHE_AT_MS, System.currentTimeMillis())
            .apply()
    }

    suspend fun fetchLiveMultiCountryServers(context: Context): List<VpnServerNode> = withContext(Dispatchers.IO) {
        for (url in DIRECTORY_URLS) {
            val csvText = runCatching {
                val conn = (URL(url).openConnection() as HttpURLConnection).apply {
                    connectTimeout = 6500
                    readTimeout = 9000
                    requestMethod = "GET"
                    instanceFollowRedirects = true
                    setRequestProperty("User-Agent", "Mozilla/5.0 (Android) MultiBrowser/1.0")
                    setRequestProperty("Accept", "text/plain,*/*")
                }
                if (conn.responseCode in 200..299) {
                    conn.inputStream.bufferedReader(StandardCharsets.UTF_8).use { it.readText() }
                } else {
                    ""
                }
            }.getOrDefault("")

            if (csvText.isNotBlank()) {
                val parsed = parseVpnGateCsv(csvText)
                if (parsed.isNotEmpty()) {
                    val diversified = interleaveByCountry(parsed)
                    saveCachedServers(context, diversified)
                    return@withContext diversified
                }
            }
        }
        emptyList()
    }

    fun parseVpnGateCsv(csvText: String): List<VpnServerNode> {
        val result = ArrayList<VpnServerNode>()
        val seenIp = HashSet<String>()
        csvText.lineSequence().forEach { rawLine ->
            val line = rawLine.trim()
            if (line.isEmpty() || line.startsWith("*") || line.startsWith("#")) return@forEach
            val cols = line.split(',')
            if (cols.size < 15) return@forEach

            val hostName = cols[0].trim()
            val ip = cols[1].trim()
            val score = cols[2].trim().toLongOrNull() ?: 0L
            val pingMs = cols[3].trim().toLongOrNull()?.takeIf { it in 1L..3000L } ?: 250L
            val speedBps = cols[4].trim().toLongOrNull() ?: 0L
            val countryName = cols[5].trim()
            val countryCode = cols[6].trim().uppercase()
            val b64Config = cols.last().trim()

            if (ip.isBlank() || countryCode.length != 2 || b64Config.length < 64) return@forEach
            if (!seenIp.add(ip)) return@forEach

            val decoded = runCatching {
                String(Base64.decode(b64Config, Base64.DEFAULT), StandardCharsets.UTF_8)
            }.getOrNull() ?: return@forEach

            if (!decoded.contains("client") || !decoded.contains("<ca>")) return@forEach

            val remoteMatch = Regex("""(?m)^\s*remote\s+(\S+)\s+(\d+)""").find(decoded)
            val remoteIp = remoteMatch?.groupValues?.getOrNull(1)?.trim().orEmpty().ifBlank { ip }
            val remotePort = remoteMatch?.groupValues?.getOrNull(2)?.trim()?.toIntOrNull() ?: 0
            if (remotePort !in 1..65535) return@forEach

            val protoMatch = Regex("""(?mi)^\s*proto\s+(tcp|udp)\S*""").find(decoded)
            val proto = protoMatch?.groupValues?.getOrNull(1)?.lowercase() ?: "tcp"
            // OpenVPN TCP endpoints can be TCP-ping verified reliably before launch
            if (proto != "tcp" && proto != "udp") return@forEach

            val normalizedOvpn = normalizeOvpnConfig(decoded)
            val geo = COUNTRY_GEO[countryCode]
            result.add(
                VpnServerNode(
                    ip = remoteIp,
                    port = remotePort,
                    proto = proto,
                    hostName = hostName,
                    countryName = countryName.ifBlank { countryCode },
                    countryCode = countryCode,
                    pingMs = pingMs,
                    speedBps = speedBps,
                    score = score,
                    ovpnConfig = normalizedOvpn,
                    timezone = geo?.timezone.orEmpty(),
                    lat = geo?.lat,
                    lon = geo?.lon
                )
            )
        }
        return result.sortedWith(
            compareByDescending<VpnServerNode> { it.proto == "tcp" }
                .thenBy { it.pingMs }
                .thenByDescending { it.speedBps }
                .thenByDescending { it.score }
        )
    }

    fun normalizeOvpnConfig(rawOvpn: String): String {
        val cleaned = rawOvpn
            .replace("\r\n", "\n")
            .lineSequence()
            .filterNot { line ->
                val l = line.trim().lowercase()
                l.startsWith("resolv-retry") ||
                    l.startsWith("connect-retry-max") ||
                    l.startsWith("server-poll-timeout") ||
                    l.startsWith("data-ciphers-fallback")
            }
            .joinToString("\n")

        val extraLines = buildString {
            if (!cleaned.contains("data-ciphers", ignoreCase = true)) {
                appendLine("data-ciphers AES-128-CBC:AES-256-CBC:AES-256-GCM:AES-128-GCM:CHACHA20-POLY1305:BF-CBC")
            }
            appendLine("data-ciphers-fallback AES-128-CBC")
            appendLine("resolv-retry 2")
            appendLine("connect-retry-max 2")
            appendLine("server-poll-timeout 5")
            if (!cleaned.contains("auth-nocache", ignoreCase = true)) {
                appendLine("auth-nocache")
            }
        }
        return "$cleaned\n$extraLines"
    }

    /**
     * Interleaves servers across countries in round-robin order (best servers per country first)
     * so Multi-Country Auto VPN visits different countries instead of sticking to one country.
     */
    fun interleaveByCountry(servers: List<VpnServerNode>): List<VpnServerNode> {
        if (servers.isEmpty()) return emptyList()
        val byCountry = servers
            .groupBy { it.countryCode }
            .mapValues { (_, list) ->
                list.sortedWith(
                    compareByDescending<VpnServerNode> { it.proto == "tcp" }
                        .thenBy { it.pingMs }
                        .thenByDescending { it.speedBps }
                ).toMutableList()
            }
        val queues = byCountry.entries
            .sortedBy { it.value.firstOrNull()?.pingMs ?: Long.MAX_VALUE }
            .map { it.value }
            .toMutableList()

        val out = ArrayList<VpnServerNode>(servers.size)
        while (queues.isNotEmpty()) {
            val iter = queues.iterator()
            while (iter.hasNext()) {
                val q = iter.next()
                if (q.isNotEmpty()) {
                    out.add(q.removeAt(0))
                }
                if (q.isEmpty()) {
                    iter.remove()
                }
            }
        }
        return out
    }

    fun summarizeCountries(servers: List<VpnServerNode>): List<VpnCountrySummary> {
        return servers
            .groupBy { it.countryCode }
            .map { (code, list) ->
                val best = list.minByOrNull { it.pingMs }
                VpnCountrySummary(
                    countryCode = code,
                    countryName = best?.countryName ?: code,
                    flagEmoji = vpnCountryCodeToFlag(code),
                    serverCount = list.size,
                    bestPingMs = best?.pingMs ?: 0L
                )
            }
            .sortedWith(compareByDescending<VpnCountrySummary> { it.serverCount }.thenBy { it.bestPingMs })
    }

    /**
     * Concurrently tests TCP reachability on a small batch of candidate servers and returns
     * the very first reachable server (often <150-450ms). UDP candidates pass through if no TCP responds.
     */
    suspend fun raceReachableServer(
        candidates: List<VpnServerNode>,
        connectTimeoutMs: Int = 850,
        maxRaceMs: Long = 1000L
    ): VpnServerNode? = withContext(Dispatchers.IO) {
        if (candidates.isEmpty()) return@withContext null
        val tcpCandidates = candidates.filter { it.proto.equals("tcp", ignoreCase = true) }
        if (tcpCandidates.isEmpty()) return@withContext candidates.firstOrNull()

        val winner = CompletableDeferred<VpnServerNode?>()
        val job = launch {
            try {
                coroutineScope {
                    tcpCandidates.map { node ->
                        async {
                            val start = System.currentTimeMillis()
                            val reachable = runCatching {
                                Socket().use { sock ->
                                    sock.connect(InetSocketAddress(node.ip, node.port), connectTimeoutMs)
                                    true
                                }
                            }.getOrDefault(false)
                            if (reachable) {
                                val rtt = (System.currentTimeMillis() - start).coerceAtLeast(1L)
                                winner.complete(node.copy(pingMs = rtt))
                            }
                        }
                    }.awaitAll()
                    winner.complete(null)
                }
            } catch (_: CancellationException) {
                winner.complete(null)
            } catch (_: Throwable) {
                winner.complete(null)
            }
        }
        val chosen = withTimeoutOrNull(maxRaceMs) { winner.await() }
        job.cancel()
        chosen ?: candidates.firstOrNull { !it.proto.equals("tcp", ignoreCase = true) }
    }
}
