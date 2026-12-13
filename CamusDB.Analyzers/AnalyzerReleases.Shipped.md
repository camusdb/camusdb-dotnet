; Shipped analyzer releases
; https://github.com/dotnet/roslyn-analyzers/blob/main/src/Microsoft.CodeAnalysis.Analyzers/ReleaseTrackingAnalyzers.Help.md

## Release 0.20.0

### New Rules

Rule ID | Category | Severity | Notes
--------|----------|----------|-------
CAMUS004 | CamusDB | Warning | RetriedDelegateSideEffectAnalyzer
CAMUS005 | CamusDB | Error | UnsupportedIsolationLevelAnalyzer
CAMUS014 | CamusDB | Warning | SwallowedTransactionExceptionAnalyzer
CAMUS015 | CamusDB | Warning | TransactionScopeAnalyzer
CAMUS016 | CamusDB | Warning | RetryLoopTransactionAnalyzer
CAMUS017 | CamusDB | Warning | PipelineCommitAnalyzer

## Release 0.20.2

; No new rules, and no change of category or severity. A "Changed Rules" entry needs one of them (RS2007).
; - CAMUS004, CAMUS014: the .editorconfig keys camusdb.retry_apis and camusdb.retry_apis_commit_after_delegate
;   add the retry APIs of the project. Every delegate argument of such an API is a retried delegate.
; - CAMUS005, CAMUS015: the .editorconfig key camusdb.only_provider (true or false) replaces the detection of
;   other ADO.NET providers by referenced types.
