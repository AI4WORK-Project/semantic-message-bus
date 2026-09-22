package eu.ai4work.semantic.benchmark;

import java.nio.charset.StandardCharsets;
import java.time.LocalDate;

/**
 * Synthetic manufacturing scheduler payloads, shaped exactly like the real
 * fixture ({@code artefacts/tests/manufacturing/valid-schedule.json} /
 * spec Annex A), for volume the fixed set of committed sample payloads
 * can't provide. Every generated payload is a distinct event (distinct
 * order/operator/drawer/date), so IRIs, and therefore graph content, differ
 * per call — this exercises the mapping/validation stages the same way a
 * real stream of distinct scheduler events would, rather than the same
 * message replayed.
 *
 * <p>Two shapes, matching the spec's own framing of "representative volumes"
 * (§8.1: "per-event data graphs in AI4Work are small (single events)"):
 * {@link #singleOrder(long)} is the documented case and the default for this
 * benchmark; {@link #batch(long, int)} varies the order count per event to
 * show how validation/mapping cost scales with graph size, since nothing in
 * the spec guarantees every producer event stays single-order forever.
 */
public final class BenchmarkPayloadGenerator {

    private static final LocalDate BASE_DATE = LocalDate.of(2026, 7, 9);

    private BenchmarkPayloadGenerator() {
    }

    /** One order, one operator, one replenishment — the Annex A shape. */
    public static byte[] singleOrder(long seq) {
        return batch(seq, 1);
    }

    /**
     * {@code orderCount} orders (and matching replenishments) in one event.
     *
     * <p>Box types repeat across orders, so each distinct box type is listed
     * once, with dimensions derived from the box type itself: a box type has
     * one shape (the manufacturing shapes require exactly one width, height
     * and depth per box shape), whatever order references it.
     */
    public static byte[] batch(long seq, int orderCount) {
        String date = BASE_DATE.plusDays(seq % 365).toString();
        String operator = "op_" + (seq % 50);
        java.util.Map<String, String> boxes = new java.util.LinkedHashMap<>();
        StringBuilder orders = new StringBuilder();
        StringBuilder replenishments = new StringBuilder();
        StringBuilder operatorOrderIds = new StringBuilder();

        for (int i = 0; i < orderCount; i++) {
            long orderId = seq * 1000 + i;
            int boxIndex = (int) (orderId % 7);
            String boxType = "box_" + boxIndex;
            int drawer = (int) (orderId % 12);
            boxes.putIfAbsent(boxType, """
                    {"type":"%s","size":{"width":%d,"height":%d,"depth":%d}}""".formatted(
                    boxType, 200 + boxIndex * 30, 150 + boxIndex * 20, 100 + boxIndex * 10));

            if (i > 0) {
                orders.append(',');
                replenishments.append(',');
                operatorOrderIds.append(',');
            }
            orders.append("""
                    {"order_id":%d,"box_type":"%s","due_date":"%sT14:00:00"}""".formatted(
                    orderId, boxType, date));
            replenishments.append("""
                    {"drawer":%d,"box":"%s","trigger_order_id":%d,"start_time":"%sT11:30:00"}""".formatted(
                    drawer, boxType, orderId, date));
            operatorOrderIds.append(orderId);
        }

        String json = """
                {"schedule_date":"%s","operators":["%s"],\
                "boxes":[%s],"orders":[%s],\
                "operator_order_lists":{"%s":[%s]},\
                "replenishments":[%s]}""".formatted(
                date, operator, String.join(",", boxes.values()), orders, operator, operatorOrderIds,
                replenishments);
        return json.getBytes(StandardCharsets.UTF_8);
    }
}
