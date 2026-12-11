# Agent guidance

Apache Calcite is a dynamic data management framework. It provides a SQL
parser and validator, a customizable cost-based optimizer, and relational
algebra operators, without a storage engine of its own.

## Tests of a change

With Gradle running on JDK 11 or later, after changing the Java sources
under `src/main` of a module, run `./gradlew <project>:test`, where
`<project>` is that module's Gradle project path, such as `:core`, and
act on the diff coverage report it prints. Once the changed lines are covered, run
`./gradlew <project>:pitestDiff -Pcribro.pitestTargetTests=<test classes>`
and act on the mutants it reports; `test` does not run it.
Mark an uncovered line that is unreachable or not worth a test with
`// diff-coverage: ignore -- <reason>`, and a mutant no caller can
observe with `// mutant: equivalent <id> -- <reason>`, where `<id>` is
the text in brackets after the mutant in the `pitestDiff` report, such
as `MathMutator#2`. Before your first measurement in a task, run
`./gradlew -q cribro`: it prints how to read both reports and how to
write the markers.

## Security

See [SECURITY.md](./SECURITY.md) before reporting a vulnerability.
