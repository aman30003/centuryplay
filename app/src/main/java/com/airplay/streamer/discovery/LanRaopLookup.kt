package com.airplay.streamer.discovery

import com.airplay.streamer.util.LogServer
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import java.net.Inet4Address
import java.net.InetAddress
import javax.jmdns.JmDNS

/** An independent Bonjour lookup, bound to the interface where Android discovered the room. */
internal class LanRaopLookup(scope: CoroutineScope, local: Inet4Address) {
    data class Room(val name: String, val port: Int, val prefixes: List<Pair<InetAddress, Int>>) {
        fun addressFrom(answerName: String, answerPort: Int, addresses: List<Inet4Address>): Inet4Address? {
            if (!answerName.equals(name, ignoreCase = true) || answerPort != port) return null
            return addresses.firstOrNull { it.isOnLink(prefixes) }
        }
    }

    private val queue = Channel<Pair<Room, (Inet4Address) -> Unit>>(Channel.UNLIMITED)

    init {
        scope.launch(Dispatchers.IO) {
            try {
                JmDNS.create(local).use { dns ->
                    for ((room, resolved) in queue) {
                        ensureActive()
                        val info = dns.getServiceInfo("_raop._tcp.local.", room.name, 2000L) ?: continue
                        room.addressFrom(info.name, info.port, info.inet4Addresses.toList())?.let(resolved)
                    }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                LogServer.d("NsdDiscovery", "Supplemental LAN discovery unavailable: ${e.message}")
            } finally {
                queue.cancel()
            }
        }
    }

    fun resolve(room: Room, resolved: (Inet4Address) -> Unit) {
        queue.trySend(room to resolved)
    }
}
