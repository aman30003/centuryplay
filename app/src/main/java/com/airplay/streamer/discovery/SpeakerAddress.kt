package com.airplay.streamer.discovery

import java.net.Inet4Address
import java.net.InetAddress
import java.nio.ByteBuffer

/** Prefer an advertised IPv4 address on the discovery link. Routed speakers remain valid. */
internal fun preferredSpeakerAddress(
    candidates: List<InetAddress>,
    localPrefixes: List<Pair<InetAddress, Int>>,
): Inet4Address? {
    val ipv4 = candidates.filterIsInstance<Inet4Address>()
    return ipv4.firstOrNull { it.isOnLink(localPrefixes) } ?: ipv4.firstOrNull()
}

internal fun Inet4Address.isOnLink(prefixes: List<Pair<InetAddress, Int>>) =
    prefixes.any { (local, prefixLength) ->
        local is Inet4Address && prefixLength in 1..32 &&
            (ByteBuffer.wrap(address).int xor ByteBuffer.wrap(local.address).int).ushr(32 - prefixLength) == 0
    }
