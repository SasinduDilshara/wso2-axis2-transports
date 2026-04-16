/*
 * Copyright (c) 2025, WSO2 LLC. (http://www.wso2.org) All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.axis2.transport.jms;

import junit.framework.TestCase;
import org.apache.axis2.transport.base.BaseConstants;
import org.mockito.Mockito;

import javax.jms.JMSException;
import javax.jms.Message;
import javax.jms.MessageConsumer;
import javax.jms.Session;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;

import static org.mockito.ArgumentMatchers.anyLong;

/**
 * Unit tests for Issue #4825: Continuous TransactionRolledBackException errors after
 * transaction timeout in WebLogic.
 *
 * <p>These tests verify the fix in
 * {@code ServiceTaskManager.MessageListenerTask#receiveMessage()} that ensures the
 * JMS consumer and session are closed and nulled on any {@link JMSException}, so they
 * are recreated on the next polling iteration instead of reusing an invalid (rolled-back)
 * session indefinitely.
 *
 * <p>Because {@code MessageListenerTask} is a private inner class with private methods,
 * reflection is used to access the relevant fields and invoke {@code receiveMessage()}.
 */
public class ServiceTaskManagerTransactionRolledBackTest extends TestCase {

    private ServiceTaskManager stm;
    private Constructor<?> mltCtor;
    private Field consumerField;
    private Field sessionField;
    private Field connectionReceivedErrorField;
    private Method receiveMessageMethod;

    @Override
    protected void setUp() throws Exception {
        stm = new ServiceTaskManager();
        stm.setServiceName("TestService");
        // cacheLevel doesn't affect forced-close (forced=true bypasses cache check),
        // but set CACHE_NONE to keep the instance coherent.
        stm.setCacheLevel(JMSConstants.CACHE_NONE);
        stm.setReceiveTimeout(1000);
        // Keep maxConsumeErrorRetryBeforeDelay at default (20); warn logging is safe in tests.

        Class<?> mltClass = Class.forName(
                "org.apache.axis2.transport.jms.ServiceTaskManager$MessageListenerTask");

        mltCtor = mltClass.getDeclaredConstructor(ServiceTaskManager.class, int.class);
        mltCtor.setAccessible(true);

        consumerField = mltClass.getDeclaredField("consumer");
        sessionField = mltClass.getDeclaredField("session");
        connectionReceivedErrorField = mltClass.getDeclaredField("connectionReceivedError");

        consumerField.setAccessible(true);
        sessionField.setAccessible(true);
        connectionReceivedErrorField.setAccessible(true);

        receiveMessageMethod = mltClass.getDeclaredMethod("receiveMessage");
        receiveMessageMethod.setAccessible(true);
    }

    /**
     * Bug-scenario test for Issue #4825.
     *
     * <p>When {@code consumer.receive()} throws a {@link JMSException} (simulating a
     * WebLogic {@code TransactionRolledBackException}), the fix must null both
     * {@code consumer} and {@code session} so they are recreated on the next poll.
     *
     * <p><b>Without the fix:</b> consumer and session remain non-null after the exception,
     * so every subsequent call to {@code receiveMessage()} skips recreation and throws the
     * same exception again — an infinite error loop. This test would <em>fail</em> on the
     * pre-fix code because {@code assertNull(consumerField.get(task))} would find the
     * consumer still set.
     *
     * <p><b>With the fix:</b> {@code closeConsumer(true)} and {@code closeSession(true)}
     * are called in the JMSException catch block, nulling both fields.
     */
    public void testJMSExceptionNullsConsumerAndSessionForRecreation() throws Exception {
        Object task = mltCtor.newInstance(stm, BaseConstants.STARTED);

        MessageConsumer mockConsumer = Mockito.mock(MessageConsumer.class);
        Session mockSession = Mockito.mock(Session.class);

        // Simulate TransactionRolledBackException message characteristic of WebLogic timeout
        JMSException txRolledBackEx =
                new JMSException("Attempt to resume an inactive transaction");
        Mockito.when(mockConsumer.receive(anyLong())).thenThrow(txRolledBackEx);

        consumerField.set(task, mockConsumer);
        sessionField.set(task, mockSession);

        Message result = (Message) receiveMessageMethod.invoke(task);

        assertNull("receiveMessage() must return null when a JMSException is thrown", result);

        // Core assertion: both fields must be null so recreation occurs on the next poll.
        assertNull("Consumer MUST be nulled after JMSException to prevent infinite error loop "
                + "(fix for Issue #4825)", consumerField.get(task));
        assertNull("Session MUST be nulled after JMSException to prevent infinite error loop "
                + "(fix for Issue #4825)", sessionField.get(task));

        assertTrue("connectionReceivedError must be set after JMSException",
                (Boolean) connectionReceivedErrorField.get(task));

        // Verify that close() was actually invoked on both mocks (not just the fields cleared)
        Mockito.verify(mockConsumer).close();
        Mockito.verify(mockSession).close();
    }

    /**
     * Edge-case test: {@code javax.jms.IllegalStateException} (e.g. a shared consumer was
     * externally closed) must NOT null the consumer or session — the existing exponential
     * back-off/retry behavior relies on them remaining set across retries.
     */
    public void testIllegalStateExceptionPreservesConsumerAndSession() throws Exception {
        Object task = mltCtor.newInstance(stm, BaseConstants.STARTED);

        MessageConsumer mockConsumer = Mockito.mock(MessageConsumer.class);
        Session mockSession = Mockito.mock(Session.class);

        // javax.jms.IllegalStateException — distinct from JMSException path
        javax.jms.IllegalStateException illegalStateEx =
                new javax.jms.IllegalStateException("JMS consumer is closed");
        Mockito.when(mockConsumer.receive(anyLong())).thenThrow(illegalStateEx);

        consumerField.set(task, mockConsumer);
        sessionField.set(task, mockSession);

        Message result = (Message) receiveMessageMethod.invoke(task);

        assertNull("receiveMessage() must return null on IllegalStateException", result);

        // Consumer and session must NOT be cleared — existing back-off relies on this
        assertNotNull("Consumer must NOT be nulled on javax.jms.IllegalStateException",
                consumerField.get(task));
        assertNotNull("Session must NOT be nulled on javax.jms.IllegalStateException",
                sessionField.get(task));

        assertTrue("connectionReceivedError must still be set on IllegalStateException",
                (Boolean) connectionReceivedErrorField.get(task));

        // close() must never be called on this path
        Mockito.verify(mockConsumer, Mockito.never()).close();
        Mockito.verify(mockSession, Mockito.never()).close();
    }

    /**
     * Verifies that {@code connectionReceivedError} is reset to {@code false} at the
     * start of each successful poll. Together with the consumer/session nulling from
     * the JMSException path, this proves the error loop can terminate: once the
     * session is recreated and the receive succeeds, the error state is cleared.
     */
    public void testConnectionReceivedErrorResetOnSuccessfulReceive() throws Exception {
        Object task = mltCtor.newInstance(stm, BaseConstants.STARTED);

        MessageConsumer mockConsumer = Mockito.mock(MessageConsumer.class);
        Session mockSession = Mockito.mock(Session.class);
        Message mockMessage = Mockito.mock(Message.class);

        Mockito.when(mockConsumer.receive(anyLong())).thenReturn(mockMessage);

        consumerField.set(task, mockConsumer);
        sessionField.set(task, mockSession);

        // Simulate a state where the previous poll had set the error flag
        connectionReceivedErrorField.set(task, true);

        Message result = (Message) receiveMessageMethod.invoke(task);

        assertNotNull("receiveMessage() must return the message on a successful receive", result);
        assertFalse("connectionReceivedError must be cleared at the start of each poll, "
                + "proving the error loop can terminate after session recreation",
                (Boolean) connectionReceivedErrorField.get(task));
    }

    /**
     * Negative test: any {@link JMSException} subtype (not only TransactionRolledBackException)
     * triggers consumer and session closure. Since the session's state after any unhandled
     * JMSException is undefined, consistent cleanup applies to all JMSException subtypes.
     */
    public void testGenericJMSExceptionAlsoNullsConsumerAndSession() throws Exception {
        Object task = mltCtor.newInstance(stm, BaseConstants.STARTED);

        MessageConsumer mockConsumer = Mockito.mock(MessageConsumer.class);
        Session mockSession = Mockito.mock(Session.class);

        JMSException genericEx = new JMSException("Broker connection lost");
        Mockito.when(mockConsumer.receive(anyLong())).thenThrow(genericEx);

        consumerField.set(task, mockConsumer);
        sessionField.set(task, mockSession);

        Message result = (Message) receiveMessageMethod.invoke(task);

        assertNull("receiveMessage() must return null on a generic JMSException", result);
        assertNull("Consumer must be nulled for any JMSException subtype",
                consumerField.get(task));
        assertNull("Session must be nulled for any JMSException subtype",
                sessionField.get(task));
    }
}
