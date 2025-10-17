grammar TradingRule;

// Parser Rules
parse
    : ruleDeclaration+ EOF
    ;

ruleDeclaration
    : 'RULE' STRING 'WHEN' condition 'THEN' action
    ;

condition
    : '(' condition ')'                          # ParenCondition
    | 'NOT' condition                            # NotCondition
    | condition 'AND' condition                  # AndCondition
    | condition 'OR' condition                   # OrCondition
    | expression                                 # ExprCondition
    ;

expression
    : fieldAccess operator value                 # ComparisonExpr
    | fieldAccess 'IN' stringList                # InExpr
    | functionCall operator value                # FunctionComparisonExpr
    ;

functionCall
    : 'average' '(' fieldAccess ',' timeWindow ')'
    ;

fieldAccess
    : 'volume'
    | 'price'
    | 'spread'
    | 'volumeBucket'
    | 'vwap'
    | 'buyPressureRatio'
    | 'priceMomentum'
    | 'volatilityScore'
    | 'anomalyScore'
    ;

operator
    : '>' | '<' | '>=' | '<=' | '==' | '!='
    ;

action
    : 'ALERT' severity STRING
    ;

severity
    : 'LOW' | 'MEDIUM' | 'HIGH' | 'CRITICAL'
    ;

stringList
    : '[' STRING (',' STRING)* ']'
    ;

value
    : NUMBER
    | STRING
    ;

timeWindow
    : '1m' | '5m' | '15m' | '1h'
    ;

// Lexer Rules
STRING
    : '"' (~["\r\n])* '"'
    ;

NUMBER
    : '-'? [0-9]+ ('.' [0-9]+)?
    ;

WS
    : [ \t\r\n]+ -> skip
    ;

COMMENT
    : '//' ~[\r\n]* -> skip
    ;
