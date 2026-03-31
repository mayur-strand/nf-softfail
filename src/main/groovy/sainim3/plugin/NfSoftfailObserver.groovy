/*
 * Copyright 2025, Seqera Labs
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package sainim3.plugin

import groovy.transform.CompileStatic
import groovy.util.logging.Slf4j
import nextflow.Session
import nextflow.trace.TraceObserverV2
import nextflow.trace.event.TaskEvent

import java.nio.file.Files
import java.nio.file.Path

@Slf4j
@CompileStatic
class NfSoftfailObserver implements TraceObserverV2 {

    private final List<Map<String,String>> records = []
    private Session session
    private int softFailureCount = 0
    private int softFailureCountCached = 0

    /**
     * Capture session (needed for output paths)
     */
    @Override
    void onFlowCreate(Session session) {
        this.session = session
    }

    @Override
    void onTaskComplete(TaskEvent event) {
        handleEvent(event, "completion")
    }

    @Override
    void onTaskCached(TaskEvent event) {
        handleEvent(event, "cached")
    }

    /**
     * Common handler for task events
     */
    private void handleEvent(TaskEvent event, String ignoreType) {

        if( !event.trace.workDir )
            return

        def trace = event.trace

        String process = trace.get('name')
        String status  = trace.get('status')
        String workDir = trace.workDir.toString()

        // Dynamic access (required — not statically defined)
        String errorAction = (String) trace.get('error_action')

        // Filter only relevant cases
        if( status == 'FAILED' && errorAction in ['IGNORE','TERMINATE'] ) {
            records << [
                process      : process,
                status       : status,
                workDir      : workDir,
                error_action : errorAction
            ]

            if( ignoreType == "completion" ) {
                softFailureCount++
            }
            
            if( ignoreType == "cached" ) {
                softFailureCountCached++
            }
        }
    }

    /**
     * Final hook — write consolidated CSV
     */
    @Override
    void onFlowComplete() {

        if( records == null || records.isEmpty() ) {
            return
        }

        Path outDir

        if( session != null && session.params != null && session.params.output_dir_path ) {
            outDir = Path.of(session.params.output_dir_path.toString())
        }
        else {
            outDir = (Path) session.getProperty('launchDir')
        }

        String timeStamp = session.params.run_timestamp.toString()

        //Files.createDirectories(outDir)

        Path outFile = outDir.resolve("error_report_${timeStamp}.csv")

        List<String> lines = new ArrayList<>()
        lines.add("process,status,logdir")

        for( Map<String,String> rec : records ) {
            lines.add(
                "${rec.process},${rec.status},${rec.workDir}".toString()
            )
        }

        Files.write(outFile, lines)
        int totalFailed = softFailureCount + softFailureCountCached
        println "\n==============================================="
        println "[PLUGIN] Supplementary Pipeline Info (soft failures)"
        println "-----------------------------------------------"
        println "Validation error tasks (soft failures): $softFailureCount"
        println "Cached error tasks (soft failures): $softFailureCountCached"
        println "Success Status: ${totalFailed == 0 ? 'Success' : 'Failure (some tasks failed)'}"
        println "===============================================\n"
    }
}