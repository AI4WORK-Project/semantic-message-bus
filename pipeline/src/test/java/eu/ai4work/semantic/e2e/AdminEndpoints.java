/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.e2e;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/** Reads the pipeline's admin endpoints; metrics are summed across every instance. */
final class AdminEndpoints {

    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    private AdminEndpoints() {
    }

    static HttpResponse<String> get(String url) {
        try {
            return HTTP.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(10)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
        } catch (IOException e) {
            throw new IllegalStateException("GET " + url + " failed: " + e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    /**
     * Sum of a Prometheus sample across instances, e.g.
     * {@code metric(urls, "sembus_records_consumed_total", Map.of("route", "manufacturing-schedule"))}.
     * A sample not (yet) exported counts as 0.
     */
    static double metric(List<String> adminUrls, String name, Map<String, String> labels) {
        double total = 0;
        for (String base : adminUrls) {
            for (String line : get(base + "/metrics").body().split("\n")) {
                if (line.startsWith("#") || !line.startsWith(name + "{")) {
                    continue;
                }
                String labelPart = line.substring(name.length(), line.lastIndexOf('}') + 1);
                boolean all = labels.entrySet().stream()
                        .allMatch(e -> labelPart.contains(e.getKey() + "=\"" + e.getValue() + "\""));
                if (all) {
                    total += Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1));
                }
            }
        }
        return total;
    }
}
