import Foundation
import Network

/// A local listener that accepts WebSocket upgrades and then never sends anything, which is how a
/// server that takes the join and does not answer looks to a client. With `replyToFirstMessage` set
/// it answers each client's first message with that frame, then stays silent, except that it answers
/// every later text frame with `replyToText` when that is set.
final class SilentWebSocketServer: @unchecked Sendable {
    private let listener: NWListener
    private let queue = DispatchQueue(label: "SilentWebSocketServer")
    private let replyToFirstMessage: Data?
    private let replyToText: String?
    // only touched on `queue`
    private var connections: [NWConnection] = []
    private var texts: [String] = []

    init(replyToFirstMessage: Data? = nil, replyToText: String? = nil) throws {
        self.replyToFirstMessage = replyToFirstMessage
        self.replyToText = replyToText
        let parameters = NWParameters.tcp
        parameters.acceptLocalOnly = true
        parameters.defaultProtocolStack.applicationProtocols.insert(NWProtocolWebSocket.Options(), at: 0)
        listener = try NWListener(using: parameters)
    }

    /// How many clients have connected so far.
    var connectionCount: Int {
        queue.sync { connections.count }
    }

    /// The text frames clients have sent after their first message.
    var receivedTexts: [String] {
        queue.sync { texts }
    }

    private func receiveTexts(on connection: NWConnection) {
        connection.receiveMessage { [weak self] content, context, _, error in
            guard let self, error == nil else { return }
            let metadata = context?.protocolMetadata(definition: NWProtocolWebSocket.definition)
            if (metadata as? NWProtocolWebSocket.Metadata)?.opcode == .text, let content {
                texts.append(String(decoding: content, as: UTF8.self))
                if let replyToText {
                    let metadata = NWProtocolWebSocket.Metadata(opcode: .text)
                    let context = NWConnection.ContentContext(identifier: "text", metadata: [metadata])
                    connection.send(content: Data(replyToText.utf8), contentContext: context, completion: .idempotent)
                }
            }
            receiveTexts(on: connection)
        }
    }

    /// Starts listening on a free port and returns the URL to connect to.
    func start() async throws -> URL {
        listener.newConnectionHandler = { [weak self] connection in
            guard let self else { return }
            connections.append(connection)
            connection.start(queue: queue)
            if let reply = replyToFirstMessage {
                connection.receiveMessage { _, _, _, error in
                    guard error == nil else { return }
                    let metadata = NWProtocolWebSocket.Metadata(opcode: .binary)
                    let context = NWConnection.ContentContext(identifier: "reply", metadata: [metadata])
                    connection.send(content: reply, contentContext: context, completion: .idempotent)
                    self.receiveTexts(on: connection)
                }
            }
        }
        let port: NWEndpoint.Port = try await withCheckedThrowingContinuation { continuation in
            listener.stateUpdateHandler = { [listener] state in
                switch state {
                case .ready:
                    listener.stateUpdateHandler = nil
                    if let port = listener.port {
                        continuation.resume(returning: port)
                    } else {
                        continuation.resume(throwing: NWError.posix(.EADDRNOTAVAIL))
                    }
                case let .failed(error):
                    listener.stateUpdateHandler = nil
                    continuation.resume(throwing: error)
                default:
                    break
                }
            }
            listener.start(queue: queue)
        }
        return URL(string: "ws://127.0.0.1:\(port.rawValue)")!
    }

    func stop() {
        listener.cancel()
        queue.sync {
            for connection in connections {
                connection.cancel()
            }
            connections = []
        }
    }
}
