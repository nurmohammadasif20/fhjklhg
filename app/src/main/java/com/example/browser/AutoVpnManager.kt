package com.example.browser

import android.content.Context
import android.content.Intent
import android.net.TrafficStats
import android.net.VpnService
import com.tim.basevpn.state.ConnectionState
import com.tim.openvpn.configuration.OpenVPNConfig
import com.tim.openvpn.connection.OpenVPNVpnConnection
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import java.util.Collections
import java.util.concurrent.atomic.AtomicReference

/**
 * Dedicated multi-country OpenVPN manager built directly on Android VpnService (OpenVPN 3 C++ via io.github.tim06:openvpn).
 * Completely independent from FreeTunnelManager ("Free IP") and WebView proxy overrides.
 */
class AutoVpnManager(context: Context) {

    private val appContext = context.applicationContext
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val connectMutex = Mutex()
    private val prefs = appContext.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)

    private val _vpnState = MutableStateFlow<AutoVpnState>(AutoVpnState.Off)
    val vpnState: StateFlow<AutoVpnState> = _vpnState.asStateFlow()

    private val _servers = MutableStateFlow<List<VpnServerNode>>(emptyList())
    val servers: StateFlow<List<VpnServerNode>> = _servers.asStateFlow()

    private val _countries = MutableStateFlow<List<VpnCountrySummary>>(emptyList())
    val countries: StateFlow<List<VpnCountrySummary>> = _countries.asStateFlow()

    private val _isRefreshing = MutableStateFlow(false)
    val isRefreshing: StateFlow<Boolean> = _isRefreshing.asStateFlow()

    private val currentTargetRef = AtomicReference<VpnServerNode?>(null)
    private val failedIps = Collections.synchronizedSet(HashSet<String>())
    @Volatile
    private var activeConnectWaiter: CompletableDeferred<Boolean>? = null
    @Volatile
    private var warmJob: Job? = null
    @Volatile
    private var trafficJob: Job? = null
    @Volatile
    private var userRequestedStop = false

    private val vpnConnection = OpenVPNVpnConnection(appContext) { state ->
        handleConnectionState(state)
    }

    init {
        val cached = AutoVpnDirectory.loadCachedServers(appContext)
        if (cached.isNotEmpty()) {
            _servers.value = cached
            _countries.value = AutoVpnDirectory.summarizeCountries(cached)
        }
    }

    fun hasVpnPermission(): Boolean = VpnService.prepare(appContext) == null

    fun prepareVpnIntent(): Intent? = VpnService.prepare(appContext)

    fun warmPoolAsync(forceRefresh: Boolean = false) {
        if (warmJob?.isActive == true) return
        if (!forceRefresh && _servers.value.size >= 15) return
        warmJob = scope.launch {
            refreshServersSuspend(forceNetwork = forceRefresh || _servers.value.isEmpty())
        }
    }

    suspend fun refreshServersSuspend(forceNetwork: Boolean = true): List<VpnServerNode> = withContext(Dispatchers.IO) {
        if (!forceNetwork && _servers.value.isNotEmpty()) return@withContext _servers.value
        _isRefreshing.value = true
        try {
            if (_servers.value.isEmpty()) {
                val cached = AutoVpnDirectory.loadCachedServers(appContext)
                if (cached.isNotEmpty()) {
                    _servers.value = cached
                    _countries.value = AutoVpnDirectory.summarizeCountries(cached)
                }
            }
            val live = AutoVpnDirectory.fetchLiveMultiCountryServers(appContext)
            if (live.isNotEmpty()) {
                _servers.value = live
                _countries.value = AutoVpnDirectory.summarizeCountries(live)
            }
            _servers.value
        } finally {
            _isRefreshing.value = false
        }
    }

    suspend fun connectFastSuspend(
        preferredCountryCode: String = "",
        rotateToDifferentCountry: Boolean = false
    ): Result<VpnServerNode> = connectMutex.withLock {
        if (!hasVpnPermission()) {
            return@withLock Result.failure(IllegalStateException("VPN permission required"))
        }
        val currentState = _vpnState.value
        if (!rotateToDifferentCountry && currentState is AutoVpnState.Connected) {
            val pref = preferredCountryCode.trim().uppercase()
            if (pref.isBlank() || currentState.server.countryCode.equals(pref, ignoreCase = true)) {
                return@withLock Result.success(currentState.server)
            }
        }

        userRequestedStop = false
        _vpnState.value = AutoVpnState.Connecting(
            server = currentTargetRef.get(),
            statusText = "Finding fast multi-country VPN..."
        )

        var pool = _servers.value
        if (pool.isEmpty()) {
            pool = refreshServersSuspend(forceNetwork = true)
        } else {
            warmPoolAsync(forceRefresh = false)
        }
        if (pool.isEmpty()) {
            _vpnState.value = AutoVpnState.Error("No VPN servers reachable right now")
            return@withLock Result.failure(IllegalStateException("No VPN servers reachable right now"))
        }

        val currentIp = currentTargetRef.get()?.ip
        val currentCountry = currentTargetRef.get()?.countryCode.orEmpty()
        val excludeCountry = if (rotateToDifferentCountry && preferredCountryCode.isBlank()) currentCountry else ""

        repeat(2) { attempt ->
            val candidates = pickCandidateBatch(
                pool = pool,
                preferredCountryCode = preferredCountryCode,
                excludeIp = currentIp,
                excludeCountry = excludeCountry,
                maxCount = 6
            )
            if (candidates.isEmpty()) {
                if (attempt == 0) {
                    failedIps.clear()
                    pool = refreshServersSuspend(forceNetwork = true)
                }
                return@repeat
            }

            val reachable = AutoVpnDirectory.raceReachableServer(
                candidates = candidates,
                connectTimeoutMs = if (attempt == 0) 850 else 1300,
                maxRaceMs = if (attempt == 0) 1050L else 1500L
            ) ?: candidates.first()

            _vpnState.value = AutoVpnState.Connecting(
                server = reachable,
                statusText = "Connecting ${reachable.countryDisplay} (${reachable.ip})..."
            )
            val ok = launchAndAwaitConnected(reachable, timeoutMs = 8000L)
            if (ok) {
                recordRecentCountryAndIp(reachable.countryCode, reachable.ip)
                return@withLock Result.success(reachable)
            } else {
                failedIps.add(reachable.ip)
                stopOpenVpnServiceOnly()
                delay(200L)
            }
        }

        if (_vpnState.value !is AutoVpnState.Connected) {
            _vpnState.value = AutoVpnState.Error("VPN handshake timed out — try next server")
        }
        Result.failure(IllegalStateException("VPN handshake timed out"))
    }

    suspend fun connectSpecificServerSuspend(server: VpnServerNode): Result<VpnServerNode> = connectMutex.withLock {
        if (!hasVpnPermission()) {
            return@withLock Result.failure(IllegalStateException("VPN permission required"))
        }
        userRequestedStop = false
        _vpnState.value = AutoVpnState.Connecting(
            server = server,
            statusText = "Connecting ${server.countryDisplay}..."
        )
        val ok = launchAndAwaitConnected(server, timeoutMs = 9500L)
        if (ok) {
            recordRecentCountryAndIp(server.countryCode, server.ip)
            Result.success(server)
        } else {
            failedIps.add(server.ip)
            stopOpenVpnServiceOnly()
            _vpnState.value = AutoVpnState.Error("Couldn't connect ${server.countryDisplay} (${server.ip})")
            Result.failure(IllegalStateException("Couldn't connect ${server.ip}"))
        }
    }

    fun disconnect() {
        userRequestedStop = true
        stopTrafficMonitor()
        activeConnectWaiter?.complete(false)
        activeConnectWaiter = null
        stopOpenVpnServiceOnly()
        currentTargetRef.set(null)
        _vpnState.value = AutoVpnState.Off
    }

    private fun stopOpenVpnServiceOnly() {
        stopTrafficMonitor()
        runCatching {
            vpnConnection.stop()
        }
    }

    private suspend fun launchAndAwaitConnected(server: VpnServerNode, timeoutMs: Long): Boolean {
        if (_vpnState.value is AutoVpnState.Connected) {
            runCatching { vpnConnection.stop() }
            delay(250L)
        }
        val waiter = CompletableDeferred<Boolean>()
        activeConnectWaiter?.complete(false)
        activeConnectWaiter = waiter
        currentTargetRef.set(server)

        val launched = withContext(Dispatchers.Main) {
            runCatching {
                val cfg = OpenVPNConfig(
                    name = "${server.shortCountryDisplay} (${server.ip})",
                    host = server.ip,
                    port = server.port,
                    type = server.proto,
                    configuration = server.ovpnConfig
                )
                vpnConnection.start(config = cfg)
                true
            }.getOrDefault(false)
        }
        if (!launched) {
            activeConnectWaiter = null
            return false
        }
        val connected = withTimeoutOrNull(timeoutMs) { waiter.await() } ?: false
        if (activeConnectWaiter === waiter) {
            activeConnectWaiter = null
        }
        return connected
    }

    private fun handleConnectionState(state: ConnectionState) {
        val target = currentTargetRef.get()
        when (state) {
            ConnectionState.CONNECTED -> {
                if (target != null) {
                    val existing = _vpnState.value as? AutoVpnState.Connected
                    _vpnState.value = AutoVpnState.Connected(
                        server = target,
                        downBytes = existing?.downBytes ?: 0L,
                        upBytes = existing?.upBytes ?: 0L,
                        downSpeedBps = existing?.downSpeedBps ?: 0L,
                        upSpeedBps = existing?.upSpeedBps ?: 0L
                    )
                    startTrafficMonitor()
                }
                activeConnectWaiter?.complete(true)
            }
            ConnectionState.CONNECTING -> {
                if (!userRequestedStop) {
                    val label = target?.countryDisplay?.let { "$it • Connecting..." } ?: "Connecting VPN..."
                    _vpnState.value = AutoVpnState.Connecting(target, label)
                }
            }
            ConnectionState.PERMISSION_NOT_GRANTED -> {
                stopTrafficMonitor()
                activeConnectWaiter?.complete(false)
                _vpnState.value = AutoVpnState.Error("VPN permission not granted")
            }
            ConnectionState.DISCONNECTED -> {
                stopTrafficMonitor()
                activeConnectWaiter?.complete(false)
                if (userRequestedStop || _vpnState.value is AutoVpnState.Connected) {
                    _vpnState.value = AutoVpnState.Off
                }
            }
            ConnectionState.DISCONNECTING,
            ConnectionState.READYFORCONNECT,
            ConnectionState.IDLE -> Unit
        }
    }

    private fun startTrafficMonitor() {
        if (trafficJob?.isActive == true) return
        trafficJob = scope.launch {
            val startRx = TrafficStats.getTotalRxBytes().coerceAtLeast(0L)
            val startTx = TrafficStats.getTotalTxBytes().coerceAtLeast(0L)
            var prevRx = startRx
            var prevTx = startTx
            while (isActive && _vpnState.value is AutoVpnState.Connected) {
                delay(2000L)
                val curRx = TrafficStats.getTotalRxBytes().coerceAtLeast(prevRx)
                val curTx = TrafficStats.getTotalTxBytes().coerceAtLeast(prevTx)
                val dRx = (curRx - prevRx).coerceAtLeast(0L)
                val dTx = (curTx - prevTx).coerceAtLeast(0L)
                prevRx = curRx
                prevTx = curTx
                val cur = _vpnState.value as? AutoVpnState.Connected ?: break
                _vpnState.value = cur.copy(
                    downBytes = (curRx - startRx).coerceAtLeast(0L),
                    upBytes = (curTx - startTx).coerceAtLeast(0L),
                    downSpeedBps = dRx / 2L,
                    upSpeedBps = dTx / 2L
                )
            }
        }
    }

    private fun stopTrafficMonitor() {
        trafficJob?.cancel()
        trafficJob = null
    }

    private fun pickCandidateBatch(
        pool: List<VpnServerNode>,
        preferredCountryCode: String,
        excludeIp: String?,
        excludeCountry: String,
        maxCount: Int
    ): List<VpnServerNode> {
        val recentCountries = getRecentCountries()
        val recentIps = getRecentIps()
        val cleanPref = preferredCountryCode.trim().uppercase()

        val base = pool.filter { node ->
            !failedIps.contains(node.ip) && node.ip != excludeIp
        }.ifEmpty { pool.filter { it.ip != excludeIp }.ifEmpty { pool } }

        val countryFiltered = if (cleanPref.isNotBlank()) {
            base.filter { it.countryCode.equals(cleanPref, ignoreCase = true) }.ifEmpty { base }
        } else {
            base
        }

        val sorted = countryFiltered.sortedWith(
            compareBy<VpnServerNode>(
                { if (excludeCountry.isNotBlank() && it.countryCode.equals(excludeCountry, ignoreCase = true)) 1 else 0 },
                { if (recentCountries.contains(it.countryCode)) 1 else 0 },
                { if (recentIps.contains(it.ip)) 1 else 0 },
                { if (it.proto == "tcp") 0 else 1 },
                { it.pingMs }
            )
        )
        return sorted.take(maxCount)
    }

    private fun getRecentCountries(): LinkedHashSet<String> {
        val raw = prefs.getString(KEY_RECENT_COUNTRIES, "").orEmpty()
        if (raw.isBlank()) return LinkedHashSet()
        return raw.split(',').map { it.trim().uppercase() }.filter { it.length == 2 }.toCollection(LinkedHashSet())
    }

    private fun getRecentIps(): LinkedHashSet<String> {
        val raw = prefs.getString(KEY_RECENT_IPS, "").orEmpty()
        if (raw.isBlank()) return LinkedHashSet()
        return raw.split(',').map { it.trim() }.filter { it.isNotEmpty() }.toCollection(LinkedHashSet())
    }

    private fun recordRecentCountryAndIp(countryCode: String, ip: String) {
        val countries = getRecentCountries()
        if (countryCode.isNotBlank()) {
            countries.remove(countryCode.uppercase())
            countries.add(countryCode.uppercase())
        }
        val trimmedCountries = if (countries.size > 6) countries.drop(countries.size - 6) else countries.toList()

        val ips = getRecentIps()
        if (ip.isNotBlank()) {
            ips.remove(ip)
            ips.add(ip)
        }
        val trimmedIps = if (ips.size > 40) ips.drop(ips.size - 40) else ips.toList()

        prefs.edit()
            .putString(KEY_RECENT_COUNTRIES, trimmedCountries.joinToString(","))
            .putString(KEY_RECENT_IPS, trimmedIps.joinToString(","))
            .apply()
    }

    fun release() {
        stopTrafficMonitor()
        runCatching { vpnConnection.stopServiceIfNeed(false) }
        scope.cancel()
    }

    companion object {
        private const val PREFS_NAME = "auto_vpn_prefs"
        private const val KEY_RECENT_COUNTRIES = "recent_vpn_countries"
        private const val KEY_RECENT_IPS = "recent_vpn_ips"
    }
}
