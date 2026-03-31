package sainim3.plugin

import nextflow.Session
import spock.lang.Specification

/**
 * Implements a basic factory test
 *
 */
class NfSoftfailObserverTest extends Specification {

    def 'should create the observer instance' () {
        given:
        def factory = new NfSoftfailFactory()
        when:
        def result = factory.create(Mock(Session))
        then:
        result.size() == 1
        result.first() instanceof NfSoftfailObserver
    }

}
