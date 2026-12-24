/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.repositories.gcs;

import org.opensearch.cli.SuppressForbidden;

import java.net.InetSocketAddress;
import java.net.Proxy;

public record ProxySettings(Proxy.Type type, InetSocketAddress socketAddress, Auth auth) {

    public sealed interface Auth {
        record None() implements Auth {
        }

        record UserPassword(String username, char[] password) implements Auth {
            @Override
            public String toString() {
                return "UserPassword[username="
                    + (username != null && !username.isEmpty() ? "****" : null)
                    + ", password="
                    + (password != null && password.length > 0 ? "****" : null)
                    + "]";
            }
        }

        record PrivateToken(byte[] token) implements Auth {
            @Override
            public String toString() {
                return "PrivateToken[token=" + (token != null && token.length > 0 ? "****" : null) + "]";
            }
        }
    }

    public static final ProxySettings NO_PROXY_SETTINGS = new ProxySettings(Proxy.Type.DIRECT, null, new Auth.None());

    @SuppressForbidden(reason = "the method is using to set up proxy host, it can be resolved and not resolved")
    public String host() {
        return socketAddress.isUnresolved() ? socketAddress.getHostString() : socketAddress.getAddress().getHostAddress();
    }

    public int port() {
        return socketAddress.getPort();
    }

    @Override
    public String toString() {
        String authStr = switch (auth) {
            case null -> "null";
            case Auth.None() -> "None";
            case Auth.UserPassword(var username, var password) -> "UserPassword[username="
                + (username != null && !username.isEmpty() ? "****" : null)
                + ", password="
                + (password != null && password.length > 0 ? "****" : null)
                + "]";
            case Auth.PrivateToken(var token) -> "PrivateToken[token=" + (token != null && token.length > 0 ? "****" : null) + "]";
        };

        return "ProxySettings["
            + "type="
            + type
            + ", host="
            + (socketAddress != null ? host() : null)
            + ", port="
            + (socketAddress != null ? port() : null)
            + ", auth="
            + authStr
            + "]";
    }
}
