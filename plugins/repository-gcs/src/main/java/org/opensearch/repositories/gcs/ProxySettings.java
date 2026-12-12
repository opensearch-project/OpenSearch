/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.repositories.gcs;

import org.opensearch.cli.SuppressForbidden;
import org.opensearch.core.common.Strings;

import java.net.InetSocketAddress;
import java.net.Proxy;

public record ProxySettings(Proxy.Type type, InetSocketAddress socketAddress, String username, char[] password) {

    public static final ProxySettings NO_PROXY_SETTINGS = new ProxySettings(Proxy.Type.DIRECT, null, null, null);

    @SuppressForbidden(reason = "the method is using to set up proxy host, it can be resolved and not resolved")
    public String host() {
        return socketAddress.isUnresolved() ? socketAddress.getHostString() : socketAddress.getAddress().getHostAddress();
    }

    public int port() {
        return socketAddress.getPort();
    }

    public boolean authenticated() {
        return Strings.isNullOrEmpty(username) == false && hasPassword();
    }

    private boolean hasPassword() {
        return password != null && password.length != 0;
    }

    @Override
    public String toString() {
        return "ProxySettings["
            + "type="
            + type
            + ", host="
            + host()
            + ", port="
            + socketAddress.getPort()
            + ", username="
            + (Strings.hasText(username) ? "****" : null)
            + ", password="
            + (hasPassword() ? "****" : null)
            + "]";
    }
}
