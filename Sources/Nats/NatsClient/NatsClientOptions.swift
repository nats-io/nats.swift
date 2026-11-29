// Copyright 2024 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import Dispatch
import Foundation
import Logging
import NIO
import NIOFoundationCompat

public class NatsClientOptions {
    private var urls: [URL] = []
    private var pingInterval: TimeInterval = 60.0
    private var reconnectWait: TimeInterval = 2.0
    private var maxReconnects: Int?
    private var connectionName: String?
    private var noEcho = false
    private var initialReconnect = false
    private var noRandomize = false
    private var auth: Auth? = nil
    private var withTls = false
    private var tlsFirst = false
    private var isTlsOptional = false
    private var ignoreDiscovered = false
    private var rootCertificate: URL? = nil
    private var clientCertificate: URL? = nil
    private var clientKey: URL? = nil
    private var serverName: String? = nil
    private var verifyByIp = false
    private var inboxPrefix: String = "_INBOX."

    public init() {}

    /// Sets the prefix for inbox subjects used for request/reply.
    /// Defaults to "_INBOX."
    public func inboxPrefix(_ prefix: String) -> NatsClientOptions {
        if prefix.isEmpty {
            self.inboxPrefix = "_INBOX."
            return self
        }
        if prefix.last != "." {
            self.inboxPrefix = prefix + "."
            return self
        }
        self.inboxPrefix = prefix
        return self
    }

    /// A list of server urls that a client can connect to.
    ///
    /// A `tls://` or `wss://` URL among them asks for TLS for every server, as
    /// ``requireTls()`` does, unless ``tlsOptional()`` is set. While anything asks for TLS, a
    /// `ws://` URL is refused: ``NatsClient/connect()`` throws
    /// ``NatsError/ConnectError/invalidConfig(_:)``, and `wss://` is the form with TLS.
    public func urls(_ urls: [URL]) -> NatsClientOptions {
        self.urls = urls.map { self.applyDefaultPort(to: $0) }
        return self

    }

    /// A single url that the client can connect to.
    ///
    /// A `tls://` or `wss://` URL asks for TLS, as ``requireTls()`` does, unless
    /// ``tlsOptional()`` is set.
    public func url(_ url: URL) -> NatsClientOptions {
        self.urls = [self.applyDefaultPort(to: url)]
        return self
    }

    /// The interval with which the client will send pings to NATS server.
    /// Defaults to 60s.
    public func pingInterval(_ pingInterval: TimeInterval) -> NatsClientOptions {
        self.pingInterval = pingInterval
        return self
    }

    /// Wait time between reconnect attempts.
    /// Defaults to 2s.
    public func reconnectWait(_ reconnectWait: TimeInterval) -> NatsClientOptions {
        self.reconnectWait = reconnectWait
        return self
    }

    /// Maximum number of reconnect attempts after each disconnect.
    /// Defaults to unlimited.
    public func maxReconnects(_ maxReconnects: Int) -> NatsClientOptions {
        self.maxReconnects = maxReconnects
        return self
    }

    /// Connection name.
    public func connectionName(_ connectionName: String) -> NatsClientOptions {
        self.connectionName = connectionName
        return self
    }

    /// NoEcho server option.
    /// If set to `true`, the server (version 1.2.0+) will not send originating
    /// messages from this connection to its own subscriptions.
    public func noEcho(_ noEcho: Bool) -> NatsClientOptions {
        self.noEcho = noEcho
        return self
    }

    /// Username and password used to connect to the server.
    public func usernameAndPassword(_ username: String, _ password: String) -> NatsClientOptions {
        if self.auth == nil {
            self.auth = Auth(user: username, password: password)
        } else {
            self.auth?.user = username
            self.auth?.password = password
        }
        return self
    }

    /// Token used for token auth to NATS server.
    public func token(_ token: String) -> NatsClientOptions {
        if self.auth == nil {
            self.auth = Auth(token: token)
        } else {
            self.auth?.token = token
        }
        return self
    }

    /// The location of a credentials file containing user JWT and Nkey seed.
    public func credentialsFile(_ credentials: URL) -> NatsClientOptions {
        if self.auth == nil {
            self.auth = Auth.fromCredentials(credentials)
        } else {
            self.auth?.credentialsPath = credentials
        }
        return self
    }

    /// The location of a public nkey file.
    /// This and ``NatsClientOptions/nkey(_:)`` are mutually exclusive.
    public func nkeyFile(_ nkey: URL) -> NatsClientOptions {
        if self.auth == nil {
            self.auth = Auth.fromNkey(nkey)
        } else {
            self.auth?.nkeyPath = nkey
        }
        return self
    }

    /// Public nkey.
    /// This and ``NatsClientOptions/nkeyFile(_:)`` are mutually exclusive.
    public func nkey(_ nkey: String) -> NatsClientOptions {
        if self.auth == nil {
            self.auth = Auth.fromNkey(nkey)
        } else {
            self.auth?.nkey = nkey
        }
        return self
    }

    /// Indicates whether the client requires an SSL connection.
    ///
    /// It asks for TLS for every server: the servers in ``urls(_:)``, the servers the cluster
    /// reports, and every reconnect. A server whose INFO offers no TLS fails the attempt with
    /// ``NatsError/ConnectError/tlsFailure(_:)`` before CONNECT, and nothing a server sends
    /// turns TLS off. A `tls://` or `wss://` URL in ``urls(_:)``,
    /// ``withTlsFirst()``, ``rootCertificates(_:)`` and ``clientCertificate(_:_:)`` ask for
    /// TLS for every server too, and so do ``tlsServerName(_:)`` and
    /// ``verifyDiscoveredServersByIp()``. A `ws://` URL is then refused, as it cannot be
    /// upgraded to TLS; `wss://` is the form with TLS. ``tlsOptional()`` cannot be set
    /// together with this option.
    public func requireTls() -> NatsClientOptions {
        self.withTls = true
        return self
    }

    /// Indicates whether the client will attempt to perform a TLS handshake first, that is
    /// before receiving the INFO protocol. This requires the server to also be
    /// configured with such option, otherwise the connection will fail.
    ///
    /// It asks for TLS for every server, as ``requireTls()`` does. A `wss://` URL has its TLS
    /// below the websocket instead. It cannot be set together with ``tlsOptional()``.
    public func withTlsFirst() -> NatsClientOptions {
        self.tlsFirst = true
        return self
    }

    /// The location of a root CAs file.
    ///
    /// It asks for TLS for every server, as ``requireTls()`` does, unless ``tlsOptional()`` is
    /// set.
    public func rootCertificates(_ rootCertificate: URL) -> NatsClientOptions {
        self.rootCertificate = rootCertificate
        return self
    }

    /// The location of a client cert file.
    ///
    /// It asks for TLS for every server, as ``requireTls()`` does, unless ``tlsOptional()`` is
    /// set.
    public func clientCertificate(_ clientCertificate: URL, _ clientKey: URL) -> NatsClientOptions {
        self.clientCertificate = clientCertificate
        self.clientKey = clientKey
        return self
    }

    /// The name the certificate of every server is verified against, and that is sent as SNI
    /// unless it is an IP address: the servers in ``urls(_:)`` and the servers the cluster
    /// reports alike.
    ///
    /// It is the first remedy when a certificate is not valid for the name the client verifies
    /// it against, for example for a server given by its IP address, and keeps verification
    /// on. It overrides the name a discovered server inherits from the server it was learned
    /// from, and ``verifyDiscoveredServersByIp()``. It asks for TLS for every server, as
    /// ``requireTls()`` does, unless ``tlsOptional()`` is set.
    public func tlsServerName(_ name: String) -> NatsClientOptions {
        self.serverName = name
        return self
    }

    /// Verifies a discovered server given as an IP address against that address instead of
    /// the host name it inherits from the server it was learned from, and sends it no SNI. It
    /// also lets the client connect to a discovered IP address that has no name to be verified
    /// against, such as one reported by a server given by its IP address.
    ///
    /// It is meant for clusters whose node certificates carry only IP addresses, and is safe
    /// only where the CA that issued those certificates is not shared with others: any
    /// certificate that CA issued for the address is accepted. It has no effect while
    /// ``tlsServerName(_:)`` is set. It asks for TLS for every server, as ``requireTls()``
    /// does, unless ``tlsOptional()`` is set.
    public func verifyDiscoveredServersByIp() -> NatsClientOptions {
        self.verifyByIp = true
        return self
    }

    /// Leaves TLS to each server: ``rootCertificates(_:)``, ``clientCertificate(_:_:)``,
    /// ``tlsServerName(_:)``, ``verifyDiscoveredServersByIp()`` and a `tls://` or `wss://` URL
    /// then no longer ask for TLS for every server. Each server is connected to as its own URL
    /// says, or, for a `nats://` URL, with TLS when its INFO requires it. A `tls://` or `wss://`
    /// URL still gets TLS.
    ///
    /// It cannot be set together with ``requireTls()`` or ``withTlsFirst()``:
    /// ``NatsClient/connect()`` then throws ``NatsError/ConnectError/invalidConfig(_:)``.
    public func tlsOptional() -> NatsClientOptions {
        self.isTlsOptional = true
        return self
    }

    /// By default the client also connects to the servers that a server reports in the
    /// `connect_urls` of its INFO, the other servers of its cluster, with the transport and TLS
    /// of the connection that reported them. With this option it connects only to the servers
    /// set with ``url(_:)`` or ``urls(_:)``, and does not wait for the INFO that nats-server
    /// 2.12.0 and later send after the first PONG.
    public func ignoreDiscoveredServers() -> NatsClientOptions {
        self.ignoreDiscovered = true
        return self
    }

    /// Indicates whether the client will retain the order of URLs to connect to provided in ``NatsClientOptions/urls(_:)``
    /// If not set, the client will randomize the server pool.
    public func retainServersOrder() -> NatsClientOptions {
        self.noRandomize = true
        return self
    }

    /// By default, ``NatsClient/connect()`` will return an error if
    /// the connection to the server cannot be established.
    ///
    /// Setting `retryOnfailedConnect()` makes the client
    /// establish the connection in the background even if the initial connect fails.
    public func retryOnfailedConnect() -> NatsClientOptions {
        self.initialReconnect = true
        return self
    }

    public func build() -> NatsClient {
        let client = NatsClient()
        client.inboxPrefix = inboxPrefix
        client.connectionHandler = ConnectionHandler(
            urls: urls,
            reconnectWait: reconnectWait,
            maxReconnects: maxReconnects,
            connectionName: connectionName,
            noEcho: noEcho,
            retainServersOrder: noRandomize,
            pingInterval: pingInterval,
            auth: auth,
            requireTls: withTls,
            tlsFirst: tlsFirst,
            tlsOptional: isTlsOptional,
            clientCertificate: clientCertificate,
            clientKey: clientKey,
            rootCertificate: rootCertificate,
            tlsServerName: serverName,
            verifyDiscoveredServersByIp: verifyByIp,
            retryOnFailedConnect: initialReconnect,
            ignoreDiscoveredServers: ignoreDiscovered
        )
        return client
    }

    private func applyDefaultPort(to url: URL) -> URL {
        guard url.port == nil, let scheme = url.scheme else {
            return url
        }

        var components = URLComponents(url: url, resolvingAgainstBaseURL: false)

        switch scheme.lowercased() {
        case "nats", "tls":
            components?.port = 4222
        case "ws":
            components?.port = 80
        case "wss":
            components?.port = 443
        default:
            break
        }

        return components?.url ?? url
    }
}
