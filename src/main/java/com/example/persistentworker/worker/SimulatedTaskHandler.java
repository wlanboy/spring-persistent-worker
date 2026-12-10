package com.example.persistentworker.worker;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.stereotype.Component;

/**
 * Platzhalter für die echte Fachlogik: jeder Schritt schläft {@link WorkTask#stepMillis()} Millisekunden.
 */
@Component
class SimulatedTaskHandler implements TaskHandler {

    private static final Logger log = LoggerFactory.getLogger(SimulatedTaskHandler.class);

    @Override
    public void executeStep(WorkTask task, int step) throws InterruptedException {
        if (log.isDebugEnabled()) {
            TaskContext ctx = TaskContext.current();
            log.debug("[{}] Aufgabe {} Schritt {}/{}", ctx.instanceId(), ctx.taskId(), step + 1, task.totalSteps());
        }
        Thread.sleep(task.stepMillis());
    }
}
