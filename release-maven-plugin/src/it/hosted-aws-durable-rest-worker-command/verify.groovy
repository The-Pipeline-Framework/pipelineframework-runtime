import groovy.json.JsonSlurper
import java.security.MessageDigest
import java.util.zip.ZipFile

def release = new JsonSlurper().parse(new File(basedir, 'app/target/pipeline-release.json'))
assert release.schemaVersion == 2
assert release.releaseVersion == 'rest-worker-command-release-1'
assert release.compiledTruthArtifactId == 'worker'
assert release.deployment.profile == 'aws-durable-java21-rest-worker-v1'
assert release.deployment.bindings.size() == 1
assert release.deployment.bindings[0].bindingId == 'command-effects'
assert release.deployment.bindings[0].capability == 'aws:dynamodb:command-effects'
assert release.deployment.entries.size() == 1
def entry = release.deployment.entries[0]
assert entry.entryId == 'worker'
assert entry.artifactId == 'worker'
assert entry.trigger == 'AWS_DURABLE_REST_WORKER'
assert entry.entryClass == 'io.quarkus.amazon.lambda.http.LambdaHttpHandler'
assert entry.bindingIds == ['command-effects']
assert release.artifacts.size() == 1
def artifact = release.artifacts[0]
assert artifact.artifactId == 'worker'
assert artifact.kind == 'lambda-zip'
assert artifact.stepIds == ['Echo']

def zipFile = new File(basedir, 'app/target/function.zip')
assert artifact.digest == 'sha256:' + MessageDigest.getInstance('SHA-256').digest(zipFile.bytes).encodeHex().toString()

new ZipFile(zipFile).withCloseable { zip ->
    def contractEntry = zip.getEntry('META-INF/pipeline/pipeline-contract.json')
    assert contractEntry != null
    def contract = new JsonSlurper().parse(zip.getInputStream(contractEntry))
    assert contract.platform == 'FUNCTION'
    assert contract.transport == 'REST'
    assert contract.steps.size() == 1
    assert contract.steps[0].authoredName == 'Echo'
    assert contract.steps[0].kind == 'command'

    def factsEntry = zip.getEntry('META-INF/tpf/runtime-capabilities.properties')
    assert factsEntry != null
    def facts = new Properties()
    facts.load(zip.getInputStream(factsEntry))
    assert facts.getProperty('commandEffectStore.provider') == 'dynamo'
    assert facts.getProperty('commandEffectStore.recoverySupported') == 'true'
    assert facts.getProperty('commandEffectStore.selectedBeans') == 'org.pipelineframework.command.DynamoCommandEffectStore'

    assert zip.getEntry('org/pipelineframework/pipeline/service/pipeline/ProcessEchoCommandClientStep.class') != null
    def httpJar = zip.getEntry(entry.entryPackagePath)
    assert httpJar != null : "Missing entry package ${entry.entryPackagePath}"
    def foundHandler = false
    new java.util.zip.ZipInputStream(zip.getInputStream(httpJar)).withCloseable { nested ->
        java.util.zip.ZipEntry member
        while ((member = nested.nextEntry) != null) {
            if (member.name == 'io/quarkus/amazon/lambda/http/LambdaHttpHandler.class') {
                foundHandler = true
                break
            }
        }
    }
    assert foundHandler : 'Missing LambdaHttpHandler.class inside declared entry package'
    assert zip.getEntry('org/pipelineframework/aws/durable/AwsDurableCoordinatorHandler.class') == null

    // Verify PAC-W1C.1 zero-boilerplate worker packaging closure inside standard worker function.zip:
    // ConfigSourceFactory SPI, bounded worker stream handler, endpoint filter, and request signer
    // are included via pipelineframework-runtime-aws with zero coordinator bloat or JDBC drivers.
    def foundConfigFactoryClass = false
    def foundConfigFactorySpi = false
    def foundBoundedStreamHandler = false
    def foundEndpointFilter = false
    def foundReadQueryGuardFilter = false
    def foundReadQueryVerifier = false
    def foundRequestSigner = false
    def foundCoordinatorClass = false
    def foundJdbcDriverSpi = false
    def inspectMember = { String name, InputStream stream ->
        if (name == 'org/pipelineframework/aws/durable/AwsDurablePinnedWorkerConfigSourceFactory.class') foundConfigFactoryClass = true
        if (name == 'org/pipelineframework/aws/durable/AwsDurableBoundedWorkerStreamHandler.class') foundBoundedStreamHandler = true
        if (name == 'org/pipelineframework/aws/durable/AwsDurableRestEndpointFilter.class') foundEndpointFilter = true
        if (name == 'org/pipelineframework/runtime/aws/query/AwsReadQueryRequestGuardFilter.class') foundReadQueryGuardFilter = true
        if (name == 'org/pipelineframework/runtime/aws/query/ReadQueryRequestSignatureVerifier.class') foundReadQueryVerifier = true
        if (name == 'org/pipelineframework/aws/durable/AwsDurableRestRequestSigner.class') foundRequestSigner = true
        if (name == 'org/pipelineframework/aws/durable/AwsDurableCoordinatorHandler.class') foundCoordinatorClass = true
        if (name == 'META-INF/services/java.sql.Driver') foundJdbcDriverSpi = true
        if (name == 'META-INF/services/io.smallrye.config.ConfigSourceFactory') {
            def spiText = new String(stream.readAllBytes(), 'UTF-8')
            if (spiText.contains('org.pipelineframework.aws.durable.AwsDurablePinnedWorkerConfigSourceFactory')) {
                foundConfigFactorySpi = true
            }
        }
    }
    zip.entries().each { ze ->
        if (ze.isDirectory()) return
        assert !ze.name.contains('aws-durable-execution-sdk') : "Worker ZIP must not bundle coordinator durable SDK: ${ze.name}"
        if (ze.name.endsWith('.jar')) {
            new java.util.zip.ZipInputStream(zip.getInputStream(ze)).withCloseable { nested ->
                java.util.zip.ZipEntry member
                while ((member = nested.nextEntry) != null) {
                    if (!member.isDirectory()) {
                        inspectMember(member.name, nested)
                    }
                }
            }
        } else {
            inspectMember(ze.name, zip.getInputStream(ze))
        }
    }
    assert foundConfigFactoryClass : 'Missing AwsDurablePinnedWorkerConfigSourceFactory.class in standard worker function.zip'
    assert foundConfigFactorySpi : 'Missing META-INF/services/io.smallrye.config.ConfigSourceFactory for AwsDurablePinnedWorkerConfigSourceFactory'
    assert foundBoundedStreamHandler : 'Missing AwsDurableBoundedWorkerStreamHandler.class in standard worker function.zip'
    assert foundEndpointFilter : 'Missing AwsDurableRestEndpointFilter.class in standard worker function.zip'
    assert foundReadQueryGuardFilter : 'Missing AwsReadQueryRequestGuardFilter.class in standard worker function.zip'
    assert foundReadQueryVerifier : 'Missing ReadQueryRequestSignatureVerifier.class in standard worker function.zip'
    assert foundRequestSigner : 'Missing AwsDurableRestRequestSigner.class in standard worker function.zip'
    assert !foundCoordinatorClass : 'Worker function.zip must not contain coordinator AwsDurableCoordinatorHandler'
    assert !foundJdbcDriverSpi : 'Worker function.zip must contain zero JDBC driver SPIs'
}

// Execute the real packaged worker classes from function.zip through an app-free shared Coordinator.
def unpackDir = new File(basedir, 'app/target/unpacked-proof')
if (unpackDir.exists()) unpackDir.deleteDir()
unpackDir.mkdirs()
new ZipFile(zipFile).withCloseable { zip ->
    zip.entries().each { ze ->
        def dest = new File(unpackDir, ze.name)
        if (ze.isDirectory()) {
            dest.mkdirs()
        } else {
            dest.parentFile.mkdirs()
            dest.bytes = zip.getInputStream(ze).bytes
        }
    }
}
def proofClasses = new File(basedir, 'app/target/proof-classes')
proofClasses.mkdirs()
def cpEntries = [unpackDir.absolutePath]
def libDir = new File(unpackDir, 'lib')
if (libDir.isDirectory()) {
    libDir.listFiles().findAll { it.name.endsWith('.jar') }.sort().each { cpEntries << it.absolutePath }
}
def sep = File.pathSeparator
def compileCp = cpEntries.join(sep)
def javaHome = System.getProperty('java.home')
def javacBin = new File(javaHome, 'bin/javac').exists() ? new File(javaHome, 'bin/javac').absolutePath : 'javac'
def javaBin = new File(javaHome, 'bin/java').exists() ? new File(javaHome, 'bin/java').absolutePath : 'java'

def proofSrc = new File(basedir, 'app/proof/PackagedRestWorkerCommandProof.java')
def compileProc = new ProcessBuilder(javacBin, '--release', '21', '-cp', compileCp, '-d', proofClasses.absolutePath, proofSrc.absolutePath)
    .redirectErrorStream(true).start()
def compileOut = compileProc.inputStream.text
assert compileProc.waitFor() == 0 : "Failed compiling packaged proof:\n${compileOut}"

def runCp = proofClasses.absolutePath + sep + compileCp
def runProc = new ProcessBuilder(javaBin, '-cp', runCp, 'org.pipelineframework.PackagedRestWorkerCommandProof',
    new File(basedir, 'app/target/pipeline-release.json').absolutePath)
    .redirectErrorStream(true).start()
def runOut = runProc.inputStream.text
assert runProc.waitFor() == 0 : "Packaged proof failed:\n${runOut}"
assert runOut.contains('PASS packaged REST/FUNCTION SYNC worker Command + Command/Await proof') : "Unexpected proof output:\n${runOut}"
return true
