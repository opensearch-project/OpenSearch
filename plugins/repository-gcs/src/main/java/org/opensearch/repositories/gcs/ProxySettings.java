/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.repositories.gcs;

import org.opensearch.core.common.Strings;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;

public record ProxySettings(Proxy.Type type, InetAddress host, int port, String username, char[] password) {

    public static final ProxySettings NO_PROXY_SETTINGS = new ProxySettings(Proxy.Type.DIRECT, null, -1, null, null);

    public boolean authenticated() {
        return Strings.isNullOrEmpty(username) == false && (password != null && password.length != 0);
    }

    public InetSocketAddress socketAddress() {
        return new InetSocketAddress(host, port);
    }

    @Override
    public String toString() {
        return "ProxySettings["
            + "type="
            + type
            + ", host="
            + host
            + ", port="
            + port
            + ", username="
            + (Strings.hasText(username) ? "****" : null)
            + ", password="
            + (password != null && password.length != 0 ? "****" : null)
            + "]";
    }
}
