/**
 * @license
 * Copyright 2022-2026 Matter.js Authors
 * SPDX-License-Identifier: Apache-2.0
 */

import { FabricManager } from "#fabric/FabricManager.js";
import { MdnsService } from "#mdns/MdnsService.js";
import { NetworkProfiles } from "#peer/NetworkProfile.js";
import { Peer } from "#peer/Peer.js";
import { PeerAddress } from "#peer/PeerAddress.js";
import { PeerConnection } from "#peer/PeerConnection.js";
import { PeerTimingParameters } from "#peer/PeerTimingParameters.js";
import { ExchangeManager } from "#protocol/ExchangeManager.js";
import { ProtocolMocks } from "#protocol/ProtocolMocks.js";
import { CaseClient } from "#session/case/CaseClient.js";
import { SessionManager } from "#session/SessionManager.js";
import {
    Abort,
    Entropy,
    Environment,
    InternalError,
    MemoryStorageDriver,
    Network,
    NetworkSimulator,
    Seconds,
    StandardCrypto,
    StorageContext,
    TransportSet,
} from "@matter/general";
import { NodeId } from "@matter/types";
import { createTestFabric } from "../interaction/interaction-utils.js";

describe("PeerConnection address expiry", () => {
    beforeEach(() => MockTime.reset());

    /**
     * A peer with a stored operational address and one discovered address.  The peer never answers Sigma1.
     */
    async function fixture() {
        const environment = new Environment("peer address expiry");
        const crypto = new StandardCrypto();
        environment.set(Entropy, crypto);
        environment.set(Network, new NetworkSimulator().addHost(1));
        const mdns = await environment.load(MdnsService);
        const storage = new MemoryStorageDriver();
        storage.initialize();
        const fabrics = new FabricManager(crypto);
        await fabrics.construction.ready;
        const fabric = createTestFabric();
        fabrics.addFabric(fabric);
        const sessions = new SessionManager({ fabrics, storage: new StorageContext(storage, ["sessions"]) });
        await sessions.construction.ready;
        const exchanges = new ExchangeManager({
            lifetime: environment,
            entropy: crypto,
            sessions,
            transports: new TransportSet(),
        });
        const context: Peer.Context = {
            join: environment.join.bind(environment),
            sessions,
            exchanges,
            names: mdns.names,
            networks: new NetworkProfiles(),
            timing: PeerTimingParameters({ delayBeforeNextAddress: Seconds(1) }),
            closed() {},
            async openSocket(address) {
                const channel = new ProtocolMocks.NetworkChannel({});
                channel.networkAddress = { type: "udp", ip: address.ip, port: address.port };
                return channel;
            },
        };
        const peer = new Peer(
            {
                address: PeerAddress({ fabricIndex: fabric.fabricIndex, nodeId: NodeId(2) }),
                operationalAddress: { type: "udp", ip: "fd00::5", port: 5540 },
            },
            context,
        );
        peer.service.addresses.add({ ip: "fd00::d", port: 5540 });

        const sigma1s = new Array<{ ip: string; abort: AbortSignal }>();
        const originalPair = CaseClient.prototype.pair;
        CaseClient.prototype.pair = async (exchange, _fabric, _nodeId, options) => {
            const channel = exchange.channel.transportChannel;
            if (!(channel instanceof ProtocolMocks.NetworkChannel) || options?.abort === undefined) {
                throw new InternalError("Unexpected CASE test channel or missing abort");
            }
            const sigma1 = { ip: channel.networkAddress.ip, abort: options.abort };
            sigma1s.push(sigma1);
            return await Abort.attempt(sigma1.abort, new Promise<never>(() => {}));
        };

        const abort = new Abort();
        const done = PeerConnection(peer, context, { abort, network: "unlimited" });
        await MockTime.macrotask;

        return {
            peer,
            sigma1s,
            async close() {
                try {
                    abort();
                    await done;
                    abort.close();
                    await peer.close();
                    await exchanges.close();
                    await sessions.close();
                    await environment.runtime.close();
                    environment[Symbol.dispose]();
                } finally {
                    CaseClient.prototype.pair = originalPair;
                }
            },
        };
    }

    it("keeps attempting a discovered address whose record expires mid-attempt", async () => {
        const f = await fixture();
        try {
            await MockTime.advance(Seconds(1));
            await MockTime.macrotask;
            expect(f.sigma1s.map(sigma1 => sigma1.ip)).deep.equal(["fd00::d"]);

            f.peer.service.addresses.delete({ ip: "fd00::d", port: 5540 });
            await f.peer.service.changed.emit();
            for (let i = 0; i < 5; i++) {
                await MockTime.advance(Seconds(1));
                await MockTime.macrotask;
            }

            expect(f.sigma1s[0].abort.aborted).false;
            expect(f.sigma1s.map(sigma1 => sigma1.ip)).deep.equal(["fd00::d"]);
        } finally {
            await f.close();
        }
    });
});
