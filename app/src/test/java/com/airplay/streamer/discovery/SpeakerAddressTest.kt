package com.airplay.streamer.discovery

import com.airplay.streamer.engine.Transport
import com.airplay.streamer.engine.hostFor
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.net.InetAddress
import java.net.Inet4Address

class SpeakerAddressTest {
    private val controller = InetAddress.getByName("192.168.10.252")
    private val bridge = InetAddress.getByName("172.18.0.1")
    private val wifi = listOf(InetAddress.getByName("192.168.10.17") to 24)

    @Test fun prefersWifiAddressInEitherOrder() {
        assertEquals(controller, preferredSpeakerAddress(listOf(bridge, controller), wifi))
        assertEquals(controller, preferredSpeakerAddress(listOf(controller, bridge), wifi))
    }

    @Test fun usesActualPrefixAndKeepsRoutedReceivers() {
        val otherSubnet = InetAddress.getByName("192.168.10.126")
        val local = listOf(InetAddress.getByName("192.168.10.240") to 25)
        assertEquals(controller, preferredSpeakerAddress(listOf(otherSubnet, controller), local))
        assertEquals(bridge, preferredSpeakerAddress(listOf(bridge), local))
        assertEquals(bridge, preferredSpeakerAddress(listOf(bridge, controller), emptyList()))
    }

    @Test fun missingControllerAddressIsRecoveredOnlyFromTheMatchingRoom() {
        val room = LanRaopLookup.Room("F45B0E6AEC16@Living Room", 6749, wifi)
        val internal = bridge as Inet4Address
        val lan = controller as Inet4Address
        assertNull(room.addressFrom(room.name, 6749, listOf(internal)))
        assertEquals(lan, room.addressFrom(room.name, 6749, listOf(internal, lan)))
        assertNull(room.addressFrom("DDC35F88FA71@Bar", 6749, listOf(lan)))
        assertNull(room.addressFrom(room.name, 6737, listOf(lan)))
    }

    @Test fun roomsOnOneControllerKeepTheirOwnPortsAndProtocolAddresses() {
        val records = listOf(
            NsdDiscovery.Record("_raop._tcp", "001122334455@Living Room", "192.168.10.252", 6749, emptyMap(), "fe80::1%wlan0"),
            NsdDiscovery.Record("_raop._tcp", "001122334466@Bar", "192.168.10.252", 6737, emptyMap(), "fe80::1%wlan0"),
            NsdDiscovery.Record("_airplay._tcp", "Living Room", "172.18.0.1", 7000, mapOf("deviceid" to "00:11:22:33:44:55")),
        )
        for (order in listOf(records, records.reversed())) {
            val devices = NsdDiscovery.merge(order).associateBy { it.identity }
            assertEquals(2, devices.size)
            val living = devices.getValue("001122334455")
            assertEquals(6749, living.raopPort)
            assertEquals("192.168.10.252", Transport.RAOP.hostFor(living))
            assertEquals("172.18.0.1", Transport.AIRPLAY2.hostFor(living))
            val bar = devices.getValue("001122334466")
            assertEquals(6737, bar.raopPort)
            assertTrue(living.sharesRaopInterface(bar))
            assertFalse(living.sharesRaopInterface(bar.copy(raopLinkLocalAddress = null)))
            assertFalse(living.sharesRaopInterface(bar.copy(raopLinkLocalAddress = "fe80::2%wlan0")))
        }
    }
}
