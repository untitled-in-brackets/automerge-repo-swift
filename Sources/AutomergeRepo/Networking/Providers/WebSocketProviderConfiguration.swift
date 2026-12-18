public import Automerge

/// The configuration options for a WebSocket network provider.
public struct WebSocketProviderConfiguration: Sendable {
    /// A Boolean value that indicates if the provider should keep the connection alive: retrying a failed
    /// initial connection and reconnecting after a drop, with backoff, until it is disconnected or the
    /// server refuses it outright.
    public let reconnectOnError: Bool
    /// The maximum number of reconnections allowed before the WebSocket provider disconnects.
    ///
    /// If ``reconnectOnError`` is `false`, this value is ignored.
    /// If `nil`, the default, the WebSocketProvider does not enforce a maximum number of retries.
    public let maxNumberOfConnectRetries: Int?
    /// The verbosity of the logs sent to the unified logging system.
    public let logLevel: LogVerbosity
    /// The text frames the provider exchanges with the server to show it is still there.
    ///
    /// If `nil`, the default, the provider sends no keepalive.
    public let keepalive: Keepalive?

    /// A text-frame keepalive, for servers that answer a fixed message and drop clients that stop sending it.
    public struct Keepalive: Sendable {
        /// The text frame the provider sends.
        public let ping: String
        /// The text frame the server answers with, which the provider discards.
        public let pong: String
        /// How long the provider waits between pings while it is peered.
        public let interval: Duration

        /// Creates a new keepalive.
        public init(ping: String, pong: String, interval: Duration) {
            precondition(interval > .zero, "Keepalive interval must be greater than zero")
            self.ping = ping
            self.pong = pong
            self.interval = interval
        }
    }

    /// The default configuration for the WebSocket network provider.
    ///
    /// In the default configuration:
    ///
    /// - `reconnectOnError` is `true`
    public static let `default` = WebSocketProviderConfiguration(reconnectOnError: true)

    /// Creates a new WebSocket network provider configuration instance.
    /// - Parameter reconnectOnError: A Boolean value that indicates if the provider should retry a failed
    /// initial connection and reconnect after a drop.
    /// - Parameter loggingAt: The verbosity of the logs sent to the unified logging system.
    /// - Parameter maxNumberOfConnectRetries: The maximum number of reconnections allowed before the WebSocket provider disconnects. If `nil`, the default, retries continue forever.
    /// - Parameter keepalive: The text frames to exchange with the server while peered. If `nil`, the default, none are sent.
    public init(
        reconnectOnError: Bool,
        loggingAt: LogVerbosity = .errorOnly,
        maxNumberOfConnectRetries: Int? = nil,
        keepalive: Keepalive? = nil
    ) {
        self.reconnectOnError = reconnectOnError
        self.maxNumberOfConnectRetries = maxNumberOfConnectRetries
        self.logLevel = loggingAt
        self.keepalive = keepalive
    }
}
