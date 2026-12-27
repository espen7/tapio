/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.espen7.tapio.remote;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import com.typesafe.config.ConfigFactory;
import io.github.espen7.tapio.actor.ActorSystem;
import io.github.espen7.tapio.actor.Address;
import io.github.espen7.tapio.actor.ExtendedActorSystem;
import io.github.espen7.tapio.remote.serialization.MiscMessageSerializer;
import io.github.espen7.tapio.remote.transport.TapioPduCodec;
import io.github.espen7.tapio.remote.transport.netty.NettyTransportSettings;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.time.Duration;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 覆盖 {@code tapio-remote} 偏差修复的定向回归测试。
 */
class Batch2RemoteAlignmentTest {

    @Test
    void addressUidFitsIn32BitIntSignExtension() {
        ActorSystem system = ActorSystem.create("batch2-uid");
        try {
            AddressUidExtension.Uid uid = AddressUidExtension.INSTANCE.get(system);
            assertEquals((long) uid.addressUid(), uid.longAddressUid());
        } finally {
            system.terminate();
        }
    }

    @Test
    void wireFormatsRejectsNullHostOrPort() {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CodedOutputStream out = CodedOutputStream.newInstance(baos);
        Address local = new Address("tapio", "sys");
        assertThrows(IllegalArgumentException.class, () -> WireFormats.writeAddressData(out, local));
    }

    @Test
    void pduCodecRejectsAssociateWithoutHandshakeInfo() throws Exception {
        ByteArrayOutputStream ctrlBaos = new ByteArrayOutputStream();
        CodedOutputStream ctrlOut = CodedOutputStream.newInstance(ctrlBaos);
        ctrlOut.writeEnum(1, WireFormats.CommandType.ASSOCIATE.number());
        ctrlOut.flush();

        ByteArrayOutputStream pduBaos = new ByteArrayOutputStream();
        CodedOutputStream pduOut = CodedOutputStream.newInstance(pduBaos);
        pduOut.writeByteArray(2, ctrlBaos.toByteArray());
        pduOut.flush();

        assertThrows(IllegalArgumentException.class,
                () -> TapioPduCodec.decodePdu(ByteString.copyFrom(pduBaos.toByteArray())));
    }

    @Test
    void endpointRegistryIdentityGuardsAndQuarantineRestore() {
        EndpointManager.EndpointRegistry registry = new EndpointManager.EndpointRegistry();
        ActorSystem system = ActorSystem.create("batch2-reg");
        try {
            Address addr = new Address("tapio", "peer", "127.0.0.1", 25520);
            var ref1 = system.deadLetters();
            var ref2 = ((ExtendedActorSystem) system).provider().ignoreRef();

            registry.registerReadOnlyEndpoint(addr, ref1, 100L);
            registry.registerReadOnlyEndpoint(addr, ref2, 200L);
            assertFalse(registry.isReadOnly(ref1));
            assertTrue(registry.isReadOnly(ref2));

            registry.unregisterEndpoint(ref1);
            assertTrue(registry.readOnlyEndpointFor(addr).isPresent());

            registry.unregisterEndpoint(ref2);
            assertTrue(registry.readOnlyEndpointFor(addr).isEmpty());

            registry.markUidAsQuarantined(addr, 300L, Duration.ofMinutes(1));
            assertEquals(Optional.of(300L), registry.quarantinedUidToRestore(addr));
        } finally {
            system.terminate();
        }
    }

    @Test
    void remoteSettingsRejectsNegativePassiveConnectionBufferSize() {
        var cfg = ConfigFactory.parseString("tapio.remote.classic.passive-connection-buffer-size = -1")
                .withFallback(ConfigFactory.defaultReference());
        assertThrows(IllegalArgumentException.class, () -> new RemoteSettings(cfg));
    }

    @Test
    void nettyTransportSettingsRejectsNegativeBufferSize() {
        var cfg = ConfigFactory.parseString("send-buffer-size = -1")
                .withFallback(ConfigFactory.defaultReference().getConfig("tapio.remote.classic.netty.tcp"));
        assertThrows(Exception.class, () -> new NettyTransportSettings(cfg));
    }

    @Test
    void miscMessageSerializerUsesAiexManifestForActorInitializationException() {
        ActorSystem system = ActorSystem.create("batch2-misc");
        try {
            MiscMessageSerializer ser = new MiscMessageSerializer((ExtendedActorSystem) system);
            var ex = io.github.espen7.tapio.actor.ActorInitializationException.apply(null, "boom", null);
            assertEquals("AIEX", ser.manifest(ex));
        } finally {
            system.terminate();
        }
    }
}
