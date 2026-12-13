# Standalone TPL Lambda regression

This Maven fixture uses the generated `PipelineRunFunctionHandler` and runs it through
`AmazonLambdaRecorder.handle` on Quarkus 4.0.1. The input and result are closed unions.
The fixture exercises named payload records, string maps, optional presence and inline
guard, projection and routing steps. The only authored Java application classes are
conventionally discovered services.

Run from this directory on JDK 25 with the candidate compiler and DSL artifacts in the
fixture's local Maven repository. The version properties select the compiler and runtime
artifacts under test. The default runtime version keeps the reported 26.12.4 boundary
under test while the compiler version tracks the fix.

```sh
../../../../mvnw -Dmaven.repo.local="$PWD/.m2/repository" clean verify
```
