@testable import AutomergeRepo
import XCTest

final class WebSocketProviderKeepaliveTests: XCTestCase {
    private struct IgnoringReceiver: NetworkEventReceiver {
        func receiveEvent(event _: NetworkAdapterEvents) async {}
    }

    private var server: SilentWebSocketServer!

    override func tearDown() async throws {
        server?.stop()
    }

    private func connectedProvider(
        keepalive: WebSocketProviderConfiguration.Keepalive?
    ) async throws -> WebSocketProvider {
        let peer = SyncV1Msg.PeerMsg(senderId: "server", targetId: "client", storageId: nil)
        server = try SilentWebSocketServer(replyToFirstMessage: SyncV1Msg.encode(peer), replyToText: "pong")
        let url = try await server.start()

        let provider = WebSocketProvider(.init(reconnectOnError: true, keepalive: keepalive))
        await provider.setDelegate(IgnoringReceiver(), as: "client", with: nil)
        try await provider.connect(to: url)
        return provider
    }

    func testPingsWhilePeeredAndStopsOnDisconnect() async throws {
        let provider = try await connectedProvider(
            keepalive: .init(ping: "ping", pong: "pong", interval: .milliseconds(50))
        )
        let server = try XCTUnwrap(server)

        let deadline = ContinuousClock.now + .seconds(3)
        while server.receivedTexts.count < 3, ContinuousClock.now < deadline {
            try await Task.sleep(for: .milliseconds(10))
        }
        XCTAssertGreaterThanOrEqual(server.receivedTexts.count, 3)
        XCTAssertEqual(Set(server.receivedTexts), ["ping"])
        // the pongs that came back did not disturb the connection
        let state = await provider.state
        XCTAssertEqual(state, .ready)

        await provider.disconnect()
        try await Task.sleep(for: .milliseconds(100))
        let pingsAtDisconnect = server.receivedTexts.count
        try await Task.sleep(for: .milliseconds(300))
        XCTAssertEqual(server.receivedTexts.count, pingsAtDisconnect)
    }

    func testSendsNoPingByDefault() async throws {
        let provider = try await connectedProvider(keepalive: nil)
        let server = try XCTUnwrap(server)

        try await Task.sleep(for: .milliseconds(300))
        XCTAssertTrue(server.receivedTexts.isEmpty)
        await provider.disconnect()
    }
}
