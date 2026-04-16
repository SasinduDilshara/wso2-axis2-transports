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
package org.apache.axis2.transport.jms.jakarta;

import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;
import junit.framework.TestCase;
import org.apache.axis2.transport.base.BaseConstants;
import org.apache.axis2.transport.jms.JMSConstants;
import org.mockito.Mockito;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;

import static org.mockito.ArgumentMatchers.anyLong;

/**
 * Unit tests for Issue #4825 (Jakarta JMS variant): Continuous
 * TransactionRolledBackException errors after transaction timeout in WebLogic.
 *
 * <p>These tests verify the fix in
 * {@code org.apache.axis2.transport.jms.jakarta.ServiceTaskManager.MessageListenerTask#receiveMessage()}
 * — the Jakarta-flavour counterpart of the javax fix — behaves identically:
 * a {@link JMSException} during {@code consumer.receive()} causes the consumer and session
 * to be closed and nulled, preventing an infinite error loop on a stale rolled-back session.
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
        stm.setServiceName("TestServiceJakarta");
        stm.setCacheLevel(JMSConstants.CACHE_NONE);
        stm.setReceiveTimeout(1000);

        Class<?> mltClass = Class.forName(
                "org.apache.axis2.transport.jms.jakarta.ServiceTaskManager$MessageListenerTask");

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
     * Bug-scenario test for Issue #4825 (Jakarta variant).
     *
     * <p>When {@code consumer.receive()} throws a {@link JMSException} (simulating a
     * WebLogic {@code TransactionRolledBackException}), both {@code consumer} and
     * {@code session} must be nulled so the next poll recreates them cleanly.
     */
    public void testJMSExceptionNullsConsumerAndSessionForRecreation() throws Exception {
        Object task = mltCtor.newInstance(stm, BaseConstants.STARTED);

        MessageConsumer mockConsumer = Mockito.mock(MessageConsumer.class);
        Session mockSession = Mockito.mock(Session.class);

        JMSException txRolledBackEx =
                new JMSException("Attempt to resume an inactive transaction");
        Mockito.when(mockConsumer.receive(anyLong())).thenThrow(txRolledBackEx);

        consumerField.set(task, mockConsumer);
        sessionField.set(task, mockSession);

        Message result = (Message) receiveMessageMethod.invoke(task);

        assertNull("receiveMessage() must return null when a JMSException is thrown", result);
        assertNull("Consumer MUST be nulled after JMSException (Jakarta) to prevent infinite "
                + "error loop (fix for Issue #4825)", consumerField.get(task));
        assertNull("Session MUST be nulled after JMSException (Jakarta) to prevent infinite "
                + "error loop (fix for Issue #4825)", sessionField.get(task));
        assertTrue("connectionReceivedError must be set after JMSException",
                (Boolean) connectionReceivedErrorField.get(task));

        Mockito.verify(mockConsumer).close();
        Mockito.verify(mockSession).close();
    }

    /**
     * Edge-case test: {@code jakarta.jms.IllegalStateException} must NOT null consumer
     * or session — the existing retry/back-off path must be preserved.
     */
    public void testIllegalStateExceptionPreservesConsumerAndSession() throws Exception {
        Object task = mltCtor.newInstance(stm, BaseConstants.STARTED);

        MessageConsumer mockConsumer = Mockito.mock(MessageConsumer.class);
        Session mockSession = Mockito.mock(Session.class);

        jakarta.jms.IllegalStateException illegalStateEx =
                new jakarta.jms.IllegalStateException("JMS consumer is closed");
        Mockito.when(mockConsumer.receive(anyLong())).thenThrow(illegalStateEx);

        consumerField.set(task, mockConsumer);
        sessionField.set(task, mockSession);

        Message result = (Message) receiveMessageMethod.invoke(task);

        assertNull("receiveMessage() must return null on IllegalStateException", result);
        assertNotNull("Consumer must NOT be nulled on jakarta.jms.IllegalStateException",
                consumerField.get(task));
        assertNotNull("Session must NOT be nulled on jakarta.jms.IllegalStateException",
                sessionField.get(task));

        Mockito.verify(mockConsumer, Mockito.never()).close();
        Mockito.verify(mockSession, Mockito.never()).close();
    }

    /**
     * Verifies {@code connectionReceivedError} is reset to {@code false} at the start of
     * a successful poll (Jakarta variant), proving the error loop terminates once a fresh
     * session successfully receives a message.
     */
    public void testConnectionReceivedErrorResetOnSuccessfulReceive() throws Exception {
        Object task = mltCtor.newInstance(stm, BaseConstants.STARTED);

        MessageConsumer mockConsumer = Mockito.mock(MessageConsumer.class);
        Session mockSession = Mockito.mock(Session.class);
        Message mockMessage = Mockito.mock(Message.class);

        Mockito.when(mockConsumer.receive(anyLong())).thenReturn(mockMessage);

        consumerField.set(task, mockConsumer);
        sessionField.set(task, mockSession);

        connectionReceivedErrorField.set(task, true);

        Message result = (Message) receiveMessageMethod.invoke(task);

        assertNotNull("receiveMessage() must return the message on success", result);
        assertFalse("connectionReceivedError must be cleared at the start of each poll",
                (Boolean) connectionReceivedErrorField.get(task));
    }

    /**
     * Negative test: a generic {@link JMSException} subtype also triggers consumer and
     * session closure (Jakarta variant).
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
        assertNull("Consumer must be nulled for any JMSException subtype (Jakarta)",
                consumerField.get(task));
        assertNull("Session must be nulled for any JMSException subtype (Jakarta)",
                sessionField.get(task));
    }
}
