package ch.xavier.tradeflow.risk.dsl;

import ch.xavier.tradeflow.risk.domain.*;

import java.util.ArrayList;
import java.util.List;

public class RuleEvaluator extends TradingRuleBaseVisitor<Object> {

    @Override
    public List<ParsedRule> visitParse(TradingRuleParser.ParseContext ctx) {
        List<ParsedRule> rules = new ArrayList<>();
        for (TradingRuleParser.RuleDeclarationContext ruleCtx : ctx.ruleDeclaration()) {
            rules.add((ParsedRule) visit(ruleCtx));
        }
        return rules;
    }

    @Override
    public ParsedRule visitRuleDeclaration(TradingRuleParser.RuleDeclarationContext ctx) {
        String name = stripQuotes(ctx.STRING().getText());
        Condition condition = (Condition) visit(ctx.condition());
        Action action = (Action) visit(ctx.action());
        return new ParsedRule(name, condition, action);
    }

    @Override
    public Condition visitParenCondition(TradingRuleParser.ParenConditionContext ctx) {
        return (Condition) visit(ctx.condition());
    }

    @Override
    public Condition visitNotCondition(TradingRuleParser.NotConditionContext ctx) {
        Condition condition = (Condition) visit(ctx.condition());
        return new NotCondition(condition);
    }

    @Override
    public Condition visitAndCondition(TradingRuleParser.AndConditionContext ctx) {
        Condition left = (Condition) visit(ctx.condition(0));
        Condition right = (Condition) visit(ctx.condition(1));
        return new AndCondition(left, right);
    }

    @Override
    public Condition visitOrCondition(TradingRuleParser.OrConditionContext ctx) {
        Condition left = (Condition) visit(ctx.condition(0));
        Condition right = (Condition) visit(ctx.condition(1));
        return new OrCondition(left, right);
    }

    @Override
    public Condition visitExprCondition(TradingRuleParser.ExprConditionContext ctx) {
        return (Condition) visit(ctx.expression());
    }

    @Override
    public Condition visitComparisonExpr(TradingRuleParser.ComparisonExprContext ctx) {
        String field = ctx.fieldAccess().getText();
        String operator = ctx.operator().getText();
        String value = ctx.value().getText();
        if (ctx.value().STRING() != null) {
            value = stripQuotes(value);
        }
        return new ComparisonCondition(field, operator, value);
    }

    @Override
    public Condition visitInExpr(TradingRuleParser.InExprContext ctx) {
        String field = ctx.fieldAccess().getText();
        List<String> values = new ArrayList<>();
        for (var stringToken : ctx.stringList().STRING()) {
            values.add(stripQuotes(stringToken.getText()));
        }
        return new InCondition(field, values);
    }

    @Override
    public Condition visitFunctionComparisonExpr(TradingRuleParser.FunctionComparisonExprContext ctx) {
        TradingRuleParser.FunctionCallContext funcCtx = ctx.functionCall();
        String functionName = "average";
        String field = funcCtx.fieldAccess().getText();
        String timeWindow = funcCtx.timeWindow().getText();
        String operator = ctx.operator().getText();
        String value = ctx.value().getText();
        if (ctx.value().STRING() != null) {
            value = stripQuotes(value);
        }
        return new FunctionCondition(functionName, field, timeWindow, operator, value);
    }

    @Override
    public Action visitAction(TradingRuleParser.ActionContext ctx) {
        Severity severity = Severity.valueOf(ctx.severity().getText());
        String message = stripQuotes(ctx.STRING().getText());
        return new Action(severity, message);
    }

    private String stripQuotes(String str) {
        if (str.startsWith("\"") && str.endsWith("\"")) {
            return str.substring(1, str.length() - 1);
        }
        return str;
    }
}
