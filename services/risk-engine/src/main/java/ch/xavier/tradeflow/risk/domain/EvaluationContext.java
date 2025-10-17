package ch.xavier.tradeflow.risk.domain;

import ch.xavier.tradeflow.risk.evaluator.FunctionEvaluator;
import ch.xavier.tradeflow.risk.state.SlidingWindowManager;

public class EvaluationContext {
    private final SlidingWindowManager windowManager;
    private final FunctionEvaluator functionEvaluator;

    public EvaluationContext(SlidingWindowManager windowManager, FunctionEvaluator functionEvaluator) {
        this.windowManager = windowManager;
        this.functionEvaluator = functionEvaluator;
    }

    public SlidingWindowManager getWindowManager() {
        return windowManager;
    }

    public FunctionEvaluator getFunctionEvaluator() {
        return functionEvaluator;
    }
}
