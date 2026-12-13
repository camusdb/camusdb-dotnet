; Unshipped analyzer release
; https://github.com/dotnet/roslyn-analyzers/blob/main/src/Microsoft.CodeAnalysis.Analyzers/ReleaseTrackingAnalyzers.Help.md

; No new rules, and no change of category or severity. A "Changed Rules" entry needs one of them (RS2007).
; Changes in this release:
; - CAMUS004, CAMUS014: the .editorconfig keys camusdb.retry_apis and camusdb.retry_apis_commit_after_delegate
;   add the retry APIs of the project. Every delegate argument of such an API is a retried delegate.
; - CAMUS005, CAMUS015: the .editorconfig key camusdb.only_provider (true or false) replaces the detection of
;   other ADO.NET providers by referenced types.
