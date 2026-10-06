/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.benchmark;

import java.nio.charset.StandardCharsets;
import java.time.LocalDate;

/**
 * Synthetic solutions in the shape of FBK's manufacturing-scheduler contract
 * (POST /schedule response; see docs/testing/fbk-contract.md), for volume the
 * committed fixtures cannot provide. Every generated message is a distinct
 * schedule: order ids are {@code seq * 1000 + i}, so IRIs differ per call and
 * nothing is replayed.
 *
 * <p>Every generated solution is conformant (guarded by
 * {@code BenchmarkPayloadGeneratorTest}): orders alternate between two
 * operators, each box type is held by exactly one enabled drawer, the
 * disabled drawer holds nothing, and the one replenishment refills the drawer
 * holding the box type of the first order, on behalf of that order.
 *
 * <p>A real FBK solution carries about 500 orders per message (one day's
 * schedule); {@link #schedule(long, int)} generates any size.
 */
public final class BenchmarkPayloadGenerator {

    private static final LocalDate BASE_DATE = LocalDate.of(2026, 7, 9);
    private static final String[] BOX = {"A", "B", "F"};
    private static final int[] DRAWER_OF_BOX = {1, 2, 3};

    private BenchmarkPayloadGenerator() {
    }

    /** A one-order schedule. */
    public static byte[] singleOrder(long seq) {
        return schedule(seq, 1);
    }

    /** Alias kept for the benchmark's --orders-per-event option. */
    public static byte[] batch(long seq, int orderCount) {
        return schedule(seq, orderCount);
    }

    public static byte[] schedule(long seq, int orderCount) {
        String date = BASE_DATE.plusDays(seq % 365).toString();
        StringBuilder dates = new StringBuilder();
        StringBuilder ids = new StringBuilder();
        StringBuilder items = new StringBuilder();
        StringBuilder heights = new StringBuilder();
        StringBuilder widths = new StringBuilder();
        StringBuilder depths = new StringBuilder();
        StringBuilder boxes = new StringBuilder();
        StringBuilder op0 = new StringBuilder();
        StringBuilder op1 = new StringBuilder();
        StringBuilder constructions = new StringBuilder();

        for (int i = 0; i < orderCount; i++) {
            long orderId = seq * 1000 + i;
            int b = (int) (orderId % BOX.length);
            String sep = i == 0 ? "" : ",";
            dates.append(sep).append('"').append(date).append('"');
            ids.append(sep).append(orderId);
            items.append(sep).append(orderId * 7 + 3);
            heights.append(sep).append(60 + orderId % 120);
            widths.append(sep).append(50 + orderId % 100);
            depths.append(sep).append(90 + orderId % 160);
            boxes.append(sep).append('"').append(BOX[b]).append('"');
            constructions.append(sep).append(DRAWER_OF_BOX[b]);
            StringBuilder list = i % 2 == 0 ? op0 : op1;
            list.append(list.length() == 0 ? "" : ",")
                    .append("{\"id\":").append(orderId).append(",\"box\":\"").append(BOX[b]).append("\"}");
        }
        long firstOrder = seq * 1000;
        int firstBox = (int) (firstOrder % BOX.length);

        String json = """
                {"operators":2,\
                "boxes":[{"box":"A","size":"L"},{"box":"B","size":"M"},{"box":"F","size":"S"}],\
                "drawers":{"lower_level":[{"drawer":1,"size":"L","enabled":true},{"drawer":2,"size":"L","enabled":true}],\
                "upper_level":[{"drawer":3,"size":"M","enabled":true},{"drawer":4,"size":"S","enabled":false}]},\
                "drawer_capacities":[{"box":"A","capacity":50},{"box":"B","capacity":60},{"box":"F","capacity":80}],\
                "box_constructions_per_replenishment":10,\
                "box_filling_durations":[{"box":"A","filling_duration":15},{"box":"B","filling_duration":12},\
                {"box":"F","filling_duration":8}],\
                "minimum_remaining_boxes":0,\
                "orders":{"date":[%s],"order":[%s],"item":[%s],"height":[%s],"width":[%s],"depth":[%s],"box":[%s]},\
                "operator_order_lists":[{"operator":0,"orders":[%s]},{"operator":1,"orders":[%s]}],\
                "is_solution_optimal":true,"index_of_fragmentation":0.0,\
                "drawer_box_mapping":[{"drawer":1,"box":"A"},{"drawer":2,"box":"B"},{"drawer":3,"box":"F"}],\
                "replenishments":[{"drawer":%d,"box":"%s","order_id":%d}],\
                "box_constructions":[%s],\
                "solver":{"objective_value":1.0,"best_objective_bound":1.0,"user_time":1.0}}""".formatted(
                dates, ids, items, heights, widths, depths, boxes, op0, op1,
                DRAWER_OF_BOX[firstBox], BOX[firstBox], firstOrder, constructions);
        return json.getBytes(StandardCharsets.UTF_8);
    }
}
