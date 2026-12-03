package org.gorti.rti;

import hla.rti1516e.CallbackModel;
import hla.rti1516e.FederateAmbassador;
import hla.rti1516e.RTIambassador;
import hla.rti1516e.RtiFactoryFactory;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

/** Provider and connection setup only; service assertions stay in the source tests. */
final class TestRti {
    private static int connections;
    private static final AtomicInteger identities = new AtomicInteger();

    static UUID uniqueId() {
        String input = System.getProperty("cross.seed", "1516") + ":"
            + System.getProperty("cross.case", "legacy") + ":"
            + System.getProperty("cross.role", "primary") + ":" + identities.incrementAndGet();
        return UUID.nameUUIDFromBytes(input.getBytes(StandardCharsets.UTF_8));
    }

    static RTIambassador ambassador() throws Exception {
        if ("portico".equals(System.getProperty("cross.rti"))) {
            return RtiFactoryFactory.getRtiFactory().getRtiAmbassador();
        }
        return RtiFactoryFactory.getRtiFactory("gorti").getRtiAmbassador();
    }

    static void connect(RTIambassador rti, FederateAmbassador callbacks) throws Exception {
        if ("portico".equals(System.getProperty("cross.rti"))) {
            int port = Integer.parseInt(System.getProperty("cross.port.base")) + connections++;
            System.setProperty("portico.jgroups.tcp.bindPort", Integer.toString(port));
            rti.connect(callbacks, CallbackModel.HLA_EVOKED);
        } else {
            rti.connect(callbacks, CallbackModel.HLA_EVOKED, System.getProperty("gorti.endpoint"));
        }
    }

    private TestRti() { }
}
