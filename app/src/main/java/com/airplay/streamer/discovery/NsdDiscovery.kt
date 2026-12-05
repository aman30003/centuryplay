package com.airplay.streamer.discovery

import android.content.Context
import android.net.ConnectivityManager
import android.net.nsd.NsdManager
import android.net.nsd.NsdServiceInfo
import android.os.Build
import android.os.ext.SdkExtensions
import android.util.Log
import com.airplay.streamer.util.LogServer
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.isActive
import java.net.Inet4Address
import java.net.Inet6Address
import java.util.concurrent.Executors

/**
 * AirPlay discovery through Android's own mDNS stack (NsdManager).
 *
 * Unlike JmDNS this needs no multicast socket or multicast lock in our process (JmDNS fails
 * with EPERM on newer Android, GitHub issue #6) and the system caches/answers mDNS for all
 * apps, which is cheaper on battery.
 *
 * Every `_raop._tcp` / `_airplay._tcp` record is kept as-is, and the device list is
 * re-derived from the full record table on every change, so a speaker that restarts or
 * re-announces one of its two services can never leave a half-merged entry behind.
 */
class NsdDiscovery(context: Context) {

    private val nsd = context.getSystemService(Context.NSD_SERVICE) as NsdManager
    private val connectivity = context.getSystemService(ConnectivityManager::class.java)
    private val tExtension = if (Build.VERSION.SDK_INT >= 33) SdkExtensions.getExtensionVersion(33) else 0
    private val executor = Executors.newSingleThreadExecutor()

    internal data class Record(
        val type: String, val name: String, val host: String, val port: Int, val txt: Map<String, String>,
        val linkLocalAddress: String? = null,
    )

    /** Emits the full, merged device list whenever it changes. Fails if NSD can't start. */
    fun devices(): Flow<List<AirPlayDevice>> = callbackFlow {
        val records = LinkedHashMap<String, Record>() // key = type|name
        val lanBrowsers = mutableMapOf<Inet4Address, LanRaopLookup>()
        val pendingRooms = mutableMapOf<String, LanRaopLookup.Room>()
        val lanAddresses = mutableMapOf<String, String>()
        val serviceCallbacks = mutableMapOf<String, NsdManager.ServiceInfoCallback>()
        val browsed = mutableMapOf<String, NsdServiceInfo>() // services the browse currently reports
        val handler = android.os.Handler(android.os.Looper.getMainLooper())
        lateinit var register: (String, NsdServiceInfo) -> Unit
        val resolveQueue = ArrayDeque<NsdServiceInfo>()
        var resolving = false
        var started = 0
        var failed = 0

        fun publish() {
            trySend(merge(records.map { (key, record) ->
                lanAddresses[key]?.let { record.copy(host = it) } ?: record
            }))
        }

        fun put(type: String, info: NsdServiceInfo) {
            val addresses = if (Build.VERSION.SDK_INT >= 34 || tExtension >= 7) info.hostAddresses
                else listOfNotNull(@Suppress("DEPRECATION") info.host)
            val network = if (Build.VERSION.SDK_INT >= 34 || tExtension >= 3) info.network else null
            val link = connectivity.getLinkProperties(network ?: connectivity.activeNetwork)
            // A scoped IPv6 answer identifies the actual discovery interface, even with a VPN default.
            val scopedAddress = addresses.filterIsInstance<Inet6Address>().firstOrNull { it.isLinkLocalAddress && it.scopeId != 0 }
            val iface = scopedAddress?.scopedInterface
            val prefixes = runCatching { iface?.interfaceAddresses.orEmpty().map { it.address to it.networkPrefixLength.toInt() } }
                .getOrDefault(emptyList()).takeIf { list -> list.any { it.first is Inet4Address } }
                ?: link?.linkAddresses.orEmpty().map { it.address to it.prefixLength }
            val selected = preferredSpeakerAddress(addresses, prefixes) ?: return
            val host = selected.hostAddress ?: return
            val txt = info.attributes.mapNotNull { (k, v) ->
                (v?.toString(Charsets.UTF_8) ?: "").let { k to it }
            }.toMap()
            val key = "$type|${info.serviceName}"
            val rec = Record(type, info.serviceName, host, info.port, txt, scopedAddress?.hostAddress)
            val old = records.put(key, rec)
            val local = prefixes.firstOrNull { it.first is Inet4Address }?.first as? Inet4Address
            val room = if (type == RAOP && local != null && !selected.isOnLink(prefixes))
                LanRaopLookup.Room(rec.name, rec.port, prefixes) else null
            val lookupChanged = pendingRooms[key] != room || old?.host != host
            if (lookupChanged) {
                pendingRooms.remove(key)
                lanAddresses.remove(key)
                if (room != null && local != null) {
                    pendingRooms[key] = room
                    val browser = lanBrowsers.getOrPut(local) { LanRaopLookup(this@callbackFlow, local) }
                    browser.resolve(room) { found ->
                        executor.execute {
                            val lanHost = found.hostAddress
                            if (pendingRooms[key] === room && isActive && lanHost != null) {
                                lanAddresses[key] = lanHost
                                LogServer.d(TAG, "LAN lookup ${room.name}: $host -> $lanHost:${room.port}")
                                publish()
                            }
                        }
                    }
                }
            }
            if (old != rec || lookupChanged) publish()
            if (old != rec) {
                LogServer.d(TAG, "${info.serviceName}: ${addresses.joinToString { it.hostAddress.orEmpty() }} -> $host:${info.port}")
            }
        }

        fun remove(type: String, name: String) {
            val key = "$type|$name"
            pendingRooms.remove(key)
            lanAddresses.remove(key)
            if (records.remove(key) != null) publish()
        }

        // Pre-Android 14: resolveService allows one resolve at a time, so queue them.
        fun resolveNext() {
            if (resolving) return
            val next = resolveQueue.removeFirstOrNull() ?: return
            resolving = true
            @Suppress("DEPRECATION")
            nsd.resolveService(next, object : NsdManager.ResolveListener {
                override fun onResolveFailed(info: NsdServiceInfo, errorCode: Int) {
                    executor.execute { resolving = false; resolveNext() }
                }

                override fun onServiceResolved(info: NsdServiceInfo) {
                    executor.execute {
                        put(typeOf(next), info)
                        resolving = false
                        resolveNext()
                    }
                }
            })
        }

        register = { type, info ->
            val key = "$type|${info.serviceName}"
            if (!serviceCallbacks.containsKey(key) && Build.VERSION.SDK_INT >= 34) {
                val cb = object : NsdManager.ServiceInfoCallback {
                    override fun onServiceInfoCallbackRegistrationFailed(errorCode: Int) {
                        Log.w(TAG, "info callback failed for ${info.serviceName}: $errorCode")
                    }
                    override fun onServiceUpdated(updated: NsdServiceInfo) = executor.execute { put(type, updated) }
                    override fun onServiceLost() = executor.execute {
                        serviceCallbacks.remove(key)?.let { if (Build.VERSION.SDK_INT >= 34) runCatching { nsd.unregisterServiceInfoCallback(it) } }
                        remove(type, info.serviceName)
                        // The browse may still list it (e.g. a TTL expired while dozing) and then
                        // never report it again: re-resolve shortly while it's still browsed.
                        handler.postDelayed({
                            executor.execute { browsed[key]?.let { register(type, it) } }
                        }, RERESOLVE_DELAY_MS)
                    }
                    override fun onServiceInfoCallbackUnregistered() {}
                }
                serviceCallbacks[key] = cb
                runCatching { nsd.registerServiceInfoCallback(info, executor, cb) }
                    .onFailure { serviceCallbacks.remove(key); Log.w(TAG, "registerServiceInfoCallback: ${it.message}") }
            }
        }

        fun listenerFor(type: String) = object : NsdManager.DiscoveryListener {
            override fun onDiscoveryStarted(serviceType: String) {
                started++
            }

            override fun onStartDiscoveryFailed(serviceType: String, errorCode: Int) {
                Log.w(TAG, "discovery of $serviceType failed: $errorCode")
                failed++
                if (failed == SERVICE_TYPES.size) close(IllegalStateException("NSD discovery unavailable ($errorCode)"))
            }

            override fun onDiscoveryStopped(serviceType: String) {}
            override fun onStopDiscoveryFailed(serviceType: String, errorCode: Int) {}

            override fun onServiceFound(info: NsdServiceInfo) {
                executor.execute {
                    val key = "$type|${info.serviceName}"
                    browsed[key] = info
                    if (Build.VERSION.SDK_INT >= 34) {
                        register(type, info)
                    } else {
                        info.serviceType = type
                        resolveQueue.addLast(info)
                        resolveNext()
                    }
                }
            }

            override fun onServiceLost(info: NsdServiceInfo) {
                executor.execute {
                    val key = "$type|${info.serviceName}"
                    browsed.remove(key)
                    serviceCallbacks.remove(key)?.let { if (Build.VERSION.SDK_INT >= 34) runCatching { nsd.unregisterServiceInfoCallback(it) } }
                    remove(type, info.serviceName)
                }
            }
        }

        val listeners = SERVICE_TYPES.map { type ->
            listenerFor(type).also { nsd.discoverServices(type, NsdManager.PROTOCOL_DNS_SD, it) }
        }
        publish()

        awaitClose {
            handler.removeCallbacksAndMessages(null)
            listeners.forEach { runCatching { nsd.stopServiceDiscovery(it) } }
            executor.execute {
                if (Build.VERSION.SDK_INT >= 34) serviceCallbacks.values.forEach { runCatching { nsd.unregisterServiceInfoCallback(it) } }
                serviceCallbacks.clear()
            }
        }
    }

    private fun typeOf(info: NsdServiceInfo): String =
        if (info.serviceType.contains("raop")) RAOP else AIRPLAY

    companion object {
        private const val TAG = "NsdDiscovery"
        const val RAOP = "_raop._tcp"
        const val AIRPLAY = "_airplay._tcp"
        private val SERVICE_TYPES = listOf(RAOP, AIRPLAY)
        private const val RERESOLVE_DELAY_MS = 5_000L

        /** Identity shared by a speaker's two records: RAOP name prefix (MAC) / AirPlay deviceid. */
        private fun identityOf(r: Record): String? = when (r.type) {
            RAOP -> r.name.substringBefore("@", "").takeIf { it.isNotEmpty() }?.uppercase()
            else -> r.txt["deviceid"]?.replace(":", "")?.uppercase()
        }

        internal fun merge(records: List<Record>): List<AirPlayDevice> {
            val groups = records.groupBy { identityOf(it) ?: "${it.host}|${it.type}|${it.name}" }
            return groups.map { (identity, recs) ->
                val raop = recs.firstOrNull { it.type == RAOP }
                val ap = recs.firstOrNull { it.type == AIRPLAY }
                val primary = ap ?: raop!!
                val name = ap?.name ?: raop!!.name
                AirPlayDevice(
                    name = name,
                    host = primary.host,
                    port = primary.port,
                    deviceId = primary.txt["pi"] ?: primary.txt["deviceid"] ?: name,
                    publicKey = ap?.txt?.get("pk") ?: raop?.txt?.get("pk"),
                    // RAOP TXT (et, cn, md, am) + AirPlay TXT (features/ft, model, manufacturer)
                    features = (raop?.txt ?: emptyMap()) + (ap?.txt ?: emptyMap()),
                    protocolVersion = if (ap != null) 2 else 1,
                    raopPort = raop?.port,
                    raopHost = raop?.host,
                    raopLinkLocalAddress = raop?.linkLocalAddress,
                    identity = identity,
                )
            }
        }
    }
}
