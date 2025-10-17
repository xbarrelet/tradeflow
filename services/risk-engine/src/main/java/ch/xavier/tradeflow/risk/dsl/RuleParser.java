package ch.xavier.tradeflow.risk.dsl;

import ch.xavier.tradeflow.risk.domain.ParsedRule;
import org.antlr.v4.runtime.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

public class RuleParser {
    private static final Logger LOG = LoggerFactory.getLogger(RuleParser.class);

    public List<ParsedRule> parseRules(String ruleText) {
        try {
            CharStream input = CharStreams.fromString(ruleText);
            TradingRuleLexer lexer = new TradingRuleLexer(input);

            lexer.removeErrorListeners();
            lexer.addErrorListener(new ErrorListener());

            CommonTokenStream tokens = new CommonTokenStream(lexer);
            TradingRuleParser parser = new TradingRuleParser(tokens);

            parser.removeErrorListeners();
            parser.addErrorListener(new ErrorListener());

            TradingRuleParser.ParseContext tree = parser.parse();

            RuleEvaluator visitor = new RuleEvaluator();
            return visitor.visitParse(tree);
        } catch (Exception e) {
            LOG.error("Failed to parse rules", e);
            throw new RuleParseException("Failed to parse rules: " + e.getMessage(), e);
        }
    }

    public ParsedRule parseRule(String ruleText) {
        List<ParsedRule> rules = parseRules(ruleText);
        if (rules.isEmpty()) {
            throw new RuleParseException("No rules found in input");
        }
        return rules.get(0);
    }

    private static class ErrorListener extends BaseErrorListener {
        @Override
        public void syntaxError(Recognizer<?, ?> recognizer,
                                Object offendingSymbol,
                                int line,
                                int charPositionInLine,
                                String msg,
                                RecognitionException e) {
            String error = String.format("Syntax error at line %d:%d - %s", line, charPositionInLine, msg);
            throw new RuleParseException(error, e);
        }
    }

    public static class RuleParseException extends RuntimeException {
        public RuleParseException(String message) {
            super(message);
        }

        public RuleParseException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
