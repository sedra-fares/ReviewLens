# Local NLP development

ReviewLens uses Java 21, Scala 2.13.18, Spark 4.2.0 and sbt 1.11.7. Use Spark 4.2.0 with Scala 2.13 for the existing `spark-submit` workflow. The sbt runner reads the project version from `project/build.properties`.

## macOS on Apple Silicon

Run these commands from the repository root. Set `SPARK_HOME` to your installed Spark 4.2.0 distribution. Set both `JAVA_HOME` and `PATH` so SDKMAN or an older Spark on `PATH` cannot select a different runtime.

```sh
export JAVA_HOME=$(/usr/libexec/java_home -v 21)
export SPARK_HOME="$HOME/spark/spark-4.2.0-bin-hadoop3"
export PATH="$JAVA_HOME/bin:$SPARK_HOME/bin:$PATH"
export SPARK_LOCAL_IP=127.0.0.1
java -version
"$SPARK_HOME/bin/spark-submit" --version
.venv/bin/python --version
```

The existing Python environment is for the dataset downloader and Kafka producer. Install its dependencies if needed. Check for the expected input before running the downloader.

```sh
.venv/bin/python -m pip install -r requirements.txt
wc -l data/raw/electronics_sample.jsonl
```

If the raw file is absent, run `.venv/bin/python data_download/download_data.py`. The expected sample has 50,000 reviews. `CleanData` overwrites the generated Scala output directory and cleaned JSONL on each run.

```sh
sbt -batch -Dreviewlens.nlp.artifact=spark-nlp-silicon update evicted compile package
jar_path=target/scala-2.13/reviewlens_2.13-1.0.0.jar
"$SPARK_HOME/bin/spark-submit" --class reviewlens.preparation.ExploreData --master 'local[*]' "$jar_path"
"$SPARK_HOME/bin/spark-submit" --class reviewlens.preparation.CleanData --master 'local[*]' "$jar_path"
"$SPARK_HOME/bin/spark-submit" --class reviewlens.preparation.ValidateData --master 'local[*]' "$jar_path"
wc -l data/processed/electronics_cleaned.jsonl
sbt -batch -Dreviewlens.nlp.artifact=spark-nlp-silicon 'Test / runMain reviewlens.nlp.NlpSmokeTest'
```

The expected validation result is 49,991 records passing field checks and zero invalid records, duplicate IDs, or out-of-order transitions. The validator reads the Spark output directory. The cleaned JSONL is a copy of the Spark part file.

The smoke test parses a small HTML fragment with Jsoup, runs `DocumentAssembler` and `Tokenizer` through an MLlib pipeline, asserts the annotations, initializes the ONNX CPU provider, and prints the actual Spark NLP JAR. It uses no model download. The forked test JVM uses the compatibility probe's Java module options and explicitly selects the Log4j 2 XML in `src/test/resources`. That XML stays out of the application JAR.

## Windows teammates

Use a native x64 Java 21 installation and Spark 4.2.0 built for Scala 2.13. Point `JAVA_HOME` and `SPARK_HOME` to those installations. In PowerShell, from the repository root:

```powershell
$env:Path = "$env:JAVA_HOME\bin;$env:SPARK_HOME\bin;$env:Path"
$env:SPARK_LOCAL_IP = "127.0.0.1"
& "$env:SPARK_HOME\bin\spark-submit.cmd" --version
sbt -batch compile package
sbt -batch "Test / runMain reviewlens.nlp.NlpSmokeTest"
```

The default dependency is `spark-nlp_2.13:7.0.1`. Use the same preparation classes and JAR as on macOS, invoking Spark through `spark-submit.cmd`. The Apple Silicon override targets native macOS ARM64. If using WSL, select dependencies for the Linux runtime and use Linux Java and Spark inside WSL. Windows runtime behavior has yet to be verified. The [data-preparation task notes](../tasks/data_preparation.md) record a Windows temporary-JAR cleanup warning.

## Compatibility notes

- Spark SQL and MLlib are provided by Spark at deployment. The existing Kafka dependency and thin `sbt package` workflow remain in place. A future NLP `spark-submit` job must supply its external dependencies through the deployment classpath.
- Spark NLP brings in Play's cache-control library, which requests parser-combinators 1.x. Spark selects 2.4.0. The build accepts this one eviction and keeps sbt's other conflict checks enabled.
- Spark 4.2.0 and Java 21 fall outside the Spark NLP 7.0.1 validation matrix. The macOS ARM64 smoke test exercises tokenization and ONNX library loading. It does not exercise model inference, sentiment, language detection, or the streaming deployment. [Spark NLP 7.0.1 installation guide](https://github.com/JohnSnowLabs/spark-nlp/blob/7.0.1/docs/en/install.md)
