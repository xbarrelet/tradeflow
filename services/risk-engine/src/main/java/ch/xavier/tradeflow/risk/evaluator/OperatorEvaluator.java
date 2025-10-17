package ch.xavier.tradeflow.risk.evaluator;

import java.math.BigDecimal;

public class OperatorEvaluator {

    public static boolean compare(Object fieldValue, String operator, String value) {
        if (fieldValue instanceof BigDecimal bd) {
            return compareBigDecimal(bd, operator, new BigDecimal(value));
        } else if (fieldValue instanceof String str) {
            return compareString(str, operator, value);
        } else if (fieldValue instanceof Number num) {
            BigDecimal bdValue = new BigDecimal(num.toString());
            return compareBigDecimal(bdValue, operator, new BigDecimal(value));
        } else {
            return compareString(fieldValue.toString(), operator, value);
        }
    }

    private static boolean compareBigDecimal(BigDecimal fieldValue, String operator, BigDecimal value) {
        int comparison = fieldValue.compareTo(value);
        return switch (operator) {
            case ">" -> comparison > 0;
            case "<" -> comparison < 0;
            case ">=" -> comparison >= 0;
            case "<=" -> comparison <= 0;
            case "==" -> comparison == 0;
            case "!=" -> comparison != 0;
            default -> throw new IllegalArgumentException("Unknown operator: " + operator);
        };
    }

    private static boolean compareString(String fieldValue, String operator, String value) {
        return switch (operator) {
            case "==" -> fieldValue.equals(value);
            case "!=" -> !fieldValue.equals(value);
            default -> throw new IllegalArgumentException("Operator " + operator + " not supported for strings");
        };
    }
}
