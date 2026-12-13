/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import javax.jms.MessageFormatException;

import org.apache.activemq.command.ActiveMQBytesMessage;
import org.apache.activemq.command.ActiveMQMapMessage;
import org.apache.activemq.command.ActiveMQMessage;
import org.apache.activemq.command.ActiveMQStreamMessage;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.apache.activemq.command.DataArrayResponse;
import org.apache.activemq.command.DataResponse;
import org.apache.activemq.command.DataStructure;
import org.apache.activemq.command.MessageDispatch;
import org.apache.activemq.command.RemoveInfo;
import org.apache.activemq.command.WireFormatInfo;
import org.apache.activemq.openwire.OpenWireFormat;
import org.apache.activemq.openwire.OpenWireFormatFactory;
import org.junit.Test;

/**
 * Tests for {@link MarshallingValidationUtils}, CVE-2026-53917
 */
public class MarshallingValidationUtilsTest {

    private static final String REMAINING_ERROR = "Read is greater than remaining available data in the stream";

    @Test
    public void testValidPrimitiveMap() throws Exception {
        Map<String, Object> nested = new HashMap<String, Object>();
        nested.put("string", "value");
        nested.put("bigString", bigString());
        nested.put("list", Arrays.<Object>asList("one", bigString(), new byte[] {1, 2, 3}, null,
                Collections.emptyList(), Collections.emptyMap(), Long.valueOf(1)));

        Map<String, Object> map = new HashMap<String, Object>();
        map.put("null", null);
        map.put("boolean", Boolean.TRUE);
        map.put("byte", Byte.valueOf((byte) 1));
        map.put("char", Character.valueOf('c'));
        map.put("short", Short.valueOf((short) 2));
        map.put("int", Integer.valueOf(3));
        map.put("long", Long.valueOf(4));
        map.put("float", Float.valueOf(5.5f));
        map.put("double", Double.valueOf(6.5d));
        map.put("bytes", new byte[] {7, 8, 9});
        map.put("emptyBytes", new byte[0]);
        map.put("string", "value");
        map.put("emptyString", "");
        map.put("unicode", "\u03a9\u4e2d\u0000");
        map.put("bigString", bigString());
        map.put("map", nested);
        map.put("emptyMap", new HashMap<String, Object>());
        map.put("emptyList", new ArrayList<Object>());

        ByteSequence data = marshal(map);
        MarshallingValidationUtils.validatePrimitiveMap(data);

        // sanity check the validated data unmarshals
        assertEquals(map.size(), MarshallingSupport.unmarshalPrimitiveMap(input(data)).size());
    }

    @Test
    public void testNullAndEmpty() throws Exception {
        MarshallingValidationUtils.validatePrimitiveMap(null);
        MarshallingValidationUtils.validateUTF8(null);
        MarshallingValidationUtils.validatePrimitiveStream(null);

        // null and empty maps
        MarshallingValidationUtils.validatePrimitiveMap(marshal(null));
        MarshallingValidationUtils.validatePrimitiveMap(marshal(new HashMap<String, Object>()));

        // no data at all is truncated
        assertInvalid(new byte[0], EOFException.class, null);
    }

    // Port of MarshallingSupportTest.testUnmarshalPrimitiveMap
    @Test
    public void testPrimitiveMapMaxDepth() throws Exception {
        Map<String, Object> testMap = new HashMap<String, Object>();
        testMap.put("key1", "value1");
        // nested map with nested collection, should require depth of 2 being allowed
        Map<String, Object> nested = new HashMap<String, Object>();
        nested.put("string", "string");
        nested.put("nested", Arrays.<Object>asList("one"));
        testMap.put("key2", nested);

        ByteSequence data = marshal(testMap);

        // allowed
        MarshallingValidationUtils.validatePrimitiveMap(data, 10);
        MarshallingValidationUtils.validatePrimitiveMap(data, 2);

        // max depth violated
        assertInvalid(data, 1, "Max unmarshaling depth: 1 exceeded, depth: 2");
    }

    // Port of MarshallingSupportTest.testUnmarshalPrimitiveList, the list is nested in a map
    // so the depth of each level is one more than in the original test
    @Test
    public void testPrimitiveListMaxDepth() throws Exception {
        List<Object> testList = new ArrayList<Object>();
        testList.add("value");
        // nested list with nested collection
        testList.add(Arrays.<Object>asList(Arrays.<Object>asList("one")));
        Map<String, Object> nested = new HashMap<String, Object>();
        nested.put("one", "two");
        nested.put("three", "four");
        testList.add(nested);

        Map<String, Object> testMap = new HashMap<String, Object>();
        testMap.put("list", testList);
        ByteSequence data = marshal(testMap);

        // allowed
        MarshallingValidationUtils.validatePrimitiveMap(data, 3);

        // max depth violated
        assertInvalid(data, 2, "Max unmarshaling depth: 2 exceeded, depth: 3");
    }

    @Test
    public void testDefaultMaxDepth() throws Exception {
        assertEquals(Byte.MAX_VALUE, MarshallingValidationUtils.DEFAULT_MAX_DEPTH);

        // the top level map has depth 0
        MarshallingValidationUtils.validatePrimitiveMap(marshal(nestedMaps(127)));
        assertInvalid(marshal(nestedMaps(128)), MarshallingValidationUtils.DEFAULT_MAX_DEPTH,
                "Max unmarshaling depth: 127 exceeded, depth: 128");
    }

    @Test(timeout = 30000)
    public void testDeeplyNestedDataDoesNotOverflowTheStack() throws Exception {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytesOut);
        for (int i = 0; i < 100000; i++) {
            out.writeInt(1);
            out.writeUTF("k");
            out.writeByte(i % 2 == 0 ? MarshallingSupport.MAP_TYPE : MarshallingSupport.LIST_TYPE);
            if (i % 2 != 0) {
                // the list holds a single map
                out.writeInt(1);
                out.writeByte(MarshallingSupport.MAP_TYPE);
            }
        }
        out.writeInt(0);
        out.close();

        assertInvalid(bytesOut.toByteSequence(), MarshallingValidationUtils.DEFAULT_MAX_DEPTH,
                "Max unmarshaling depth: 127 exceeded");
    }

    @Test
    public void testLargeMapSize() throws Exception {
        // map size without any data
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytesOut);
        out.writeInt(Integer.MAX_VALUE);
        out.close();
        assertInvalid(bytesOut.toByteSequence(), REMAINING_ERROR);

        // map size larger than the entries that follow
        bytesOut = new ByteArrayOutputStream();
        out = new DataOutputStream(bytesOut);
        out.writeInt(1024 * 1024);
        out.writeUTF("key");
        MarshallingSupport.marshalInt(out, 1);
        out.writeUTF("other");
        MarshallingSupport.marshalString(out, "value");
        out.close();
        assertInvalid(bytesOut.toByteSequence(), REMAINING_ERROR);

        // one more entry than present
        bytesOut = new ByteArrayOutputStream();
        out = new DataOutputStream(bytesOut);
        out.writeInt(2);
        out.writeUTF("key");
        MarshallingSupport.marshalInt(out, 1);
        out.close();
        assertInvalid(bytesOut.toByteSequence(), EOFException.class, null);
    }

    @Test
    public void testLargeNestedMapSize() throws Exception {
        assertInvalid(mapWithValue(MarshallingSupport.MAP_TYPE, Integer.MAX_VALUE), REMAINING_ERROR);
    }

    @Test
    public void testLargeListSize() throws Exception {
        assertInvalid(mapWithValue(MarshallingSupport.LIST_TYPE, Integer.MAX_VALUE), REMAINING_ERROR);
        // stock unmarshaling can't create a list with a negative size either
        assertInvalid(mapWithValue(MarshallingSupport.LIST_TYPE, -1), "Invalid negative size: -1");
    }

    @Test
    public void testLargeByteArray() throws Exception {
        assertInvalid(mapWithValue(MarshallingSupport.BYTE_ARRAY_TYPE, Integer.MAX_VALUE), REMAINING_ERROR);
        assertInvalid(mapWithValue(MarshallingSupport.BYTE_ARRAY_TYPE, 4), REMAINING_ERROR);

        // stock unmarshaling can't create an array with a negative size either
        ByteSequence negative = mapWithValue(MarshallingSupport.BYTE_ARRAY_TYPE, -1);
        try {
            MarshallingSupport.unmarshalPrimitiveMap(input(negative));
            fail("Should not be able to unmarshal a negative array size");
        } catch (NegativeArraySizeException expected) {
        }
        assertInvalid(negative, "Invalid negative size: -1");
    }

    @Test
    public void testLargeString() throws Exception {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytesOut);
        out.writeInt(1);
        out.writeUTF("key");
        out.writeByte(MarshallingSupport.STRING_TYPE);
        out.writeShort(0xFFFF);
        out.writeBytes("abc");
        out.close();
        assertInvalid(bytesOut.toByteSequence(), REMAINING_ERROR);
    }

    @Test
    public void testLargeBigString() throws Exception {
        assertInvalid(mapWithValue(MarshallingSupport.BIG_STRING_TYPE, Integer.MAX_VALUE), REMAINING_ERROR);
        // top level values are read as a buffer of the given size which can't be negative
        assertInvalid(mapWithValue(MarshallingSupport.BIG_STRING_TYPE, -1), "Invalid negative size: -1");

        // nested values are read as a String which is huge or null for a negative size
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytesOut);
        out.writeInt(1);
        out.writeUTF("key");
        out.writeByte(MarshallingSupport.LIST_TYPE);
        out.writeInt(1);
        out.writeByte(MarshallingSupport.BIG_STRING_TYPE);
        out.writeInt(Integer.MAX_VALUE);
        out.writeBytes("abc");
        out.close();
        assertInvalid(bytesOut.toByteSequence(), REMAINING_ERROR);

        bytesOut = new ByteArrayOutputStream();
        out = new DataOutputStream(bytesOut);
        out.writeInt(1);
        out.writeUTF("key");
        out.writeByte(MarshallingSupport.LIST_TYPE);
        out.writeInt(1);
        out.writeByte(MarshallingSupport.BIG_STRING_TYPE);
        out.writeInt(-1);
        out.close();
        ByteSequence nullString = bytesOut.toByteSequence();
        MarshallingValidationUtils.validatePrimitiveMap(nullString);
        List<?> list = (List<?>) MarshallingSupport.unmarshalPrimitiveMap(input(nullString)).get("key");
        assertEquals(1, list.size());
        assertNull(list.get(0));
    }

    @Test
    public void testLargeKey() throws Exception {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytesOut);
        out.writeInt(1);
        out.writeShort(0xFFFF);
        out.writeBytes("key");
        out.close();
        assertInvalid(bytesOut.toByteSequence(), REMAINING_ERROR);
    }

    @Test
    public void testUnknownTypeAndTruncatedValue() throws Exception {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytesOut);
        out.writeInt(1);
        out.writeUTF("key");
        out.writeByte(99);
        out.close();
        assertInvalid(bytesOut.toByteSequence(), "Unknown primitive type: 99");

        bytesOut = new ByteArrayOutputStream();
        out = new DataOutputStream(bytesOut);
        out.writeInt(1);
        out.writeUTF("key");
        out.writeByte(MarshallingSupport.LONG_TYPE);
        out.writeInt(1);
        out.close();
        assertInvalid(bytesOut.toByteSequence(), EOFException.class, null);
    }

    @Test
    public void testUTF8() throws Exception {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytesOut);
        MarshallingSupport.writeUTF8(out, bigString());
        out.close();
        MarshallingValidationUtils.validateUTF8(bytesOut.toByteSequence());

        bytesOut = new ByteArrayOutputStream();
        out = new DataOutputStream(bytesOut);
        MarshallingSupport.writeUTF8(out, null);
        out.close();
        MarshallingValidationUtils.validateUTF8(bytesOut.toByteSequence());

        bytesOut = new ByteArrayOutputStream();
        out = new DataOutputStream(bytesOut);
        out.writeInt(Integer.MAX_VALUE);
        out.writeBytes("abc");
        out.close();
        try {
            MarshallingValidationUtils.validateUTF8(bytesOut.toByteSequence());
            fail("Should have failed validation");
        } catch (IOException e) {
            assertEquals(REMAINING_ERROR, e.getMessage());
        }

        try {
            MarshallingValidationUtils.validateUTF8(new ByteSequence(new byte[] {0, 0}));
            fail("Should have failed validation");
        } catch (EOFException expected) {
        }
    }

    @Test
    public void testPrimitiveStream() throws Exception {
        ActiveMQStreamMessage message = new ActiveMQStreamMessage();
        message.writeBoolean(true);
        message.writeByte((byte) 1);
        message.writeShort((short) 2);
        message.writeChar('c');
        message.writeInt(3);
        message.writeLong(4);
        message.writeFloat(5.5f);
        message.writeDouble(6.5d);
        message.writeString("value");
        message.writeString(bigString());
        message.writeString(null);
        message.writeBytes(new byte[] {7, 8, 9});
        message.writeObject(null);
        message.storeContent();
        MarshallingValidationUtils.validatePrimitiveStream(message.getContent());
        MarshallingValidationUtils.validatePrimitiveStream(new ByteSequence(new byte[0]));

        assertInvalidStream(MarshallingSupport.BYTE_ARRAY_TYPE, Integer.MAX_VALUE, REMAINING_ERROR);
        assertInvalidStream(MarshallingSupport.BYTE_ARRAY_TYPE, -1, "Invalid negative size: -1");
        assertInvalidStream(MarshallingSupport.BIG_STRING_TYPE, Integer.MAX_VALUE, REMAINING_ERROR);
        assertInvalidStream((byte) 99, 0, "Unknown primitive type: 99");

        // a negative big string size is read as a null String
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytesOut);
        out.writeByte(MarshallingSupport.BIG_STRING_TYPE);
        out.writeInt(-1);
        out.close();
        MarshallingValidationUtils.validatePrimitiveStream(bytesOut.toByteSequence());
    }

    @Test
    public void testValidateMessageProperties() throws Exception {
        ActiveMQMessage valid = new ActiveMQMessage();
        valid.setStringProperty("string", "value");
        valid.setIntProperty("int", 1);
        valid.beforeMarshall(null);
        assertNotNull(valid.getMarshalledProperties());
        MarshallingValidationUtils.validateMessage(valid);
        assertNotNull(valid.getMarshalledProperties());
        assertEquals("value", valid.getStringProperty("string"));

        ActiveMQMessage invalid = new ActiveMQMessage();
        invalid.setMarshalledProperties(mapWithValue(MarshallingSupport.LIST_TYPE, Integer.MAX_VALUE));
        try {
            MarshallingValidationUtils.validateMessage(invalid);
            fail("Should have failed validation");
        } catch (MessageFormatException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("properties"));
            assertTrue(e.getMessage(), e.getMessage().contains(REMAINING_ERROR));
            assertTrue(e.getLinkedException() instanceof EOFException);
        }
        // the invalid data is gone so nothing can unmarshal it later on
        assertNull(invalid.getMarshalledProperties());
        assertTrue(invalid.getProperties().isEmpty());
        assertNotNull(invalid.toString());
    }

    @Test
    public void testValidateMessageBody() throws Exception {
        ActiveMQMapMessage map = new ActiveMQMapMessage();
        map.setString("string", "value");
        map.setBytes("bytes", new byte[] {1, 2, 3});
        map.storeContentAndClear();
        MarshallingValidationUtils.validateMessage(map);
        assertEquals("value", map.getString("string"));

        ActiveMQMapMessage compressedMap = new ActiveMQMapMessage();
        compressedMap.setString("string", "value");
        compressedMap.compress();
        assertTrue(compressedMap.isCompressed());
        MarshallingValidationUtils.validateMessage(compressedMap);

        ActiveMQTextMessage text = new ActiveMQTextMessage();
        text.setText("text");
        text.storeContentAndClear();
        MarshallingValidationUtils.validateMessage(text);
        assertEquals("text", text.getText());

        ActiveMQStreamMessage stream = new ActiveMQStreamMessage();
        stream.writeString("value");
        stream.storeContent();
        MarshallingValidationUtils.validateMessage(stream);

        // bodies that aren't unmarshaled by MarshallingSupport are not checked
        ActiveMQBytesMessage bytes = new ActiveMQBytesMessage();
        bytes.setContent(new ByteSequence(new byte[] {0x7F, -1, -1, -1}));
        MarshallingValidationUtils.validateMessage(bytes);

        ActiveMQMapMessage invalidMap = new ActiveMQMapMessage();
        invalidMap.setContent(mapWithValue(MarshallingSupport.BYTE_ARRAY_TYPE, Integer.MAX_VALUE));
        assertInvalidBody(invalidMap);
        assertTrue(invalidMap.getContentMap().isEmpty());

        ActiveMQTextMessage invalidText = new ActiveMQTextMessage();
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytesOut);
        out.writeInt(Integer.MAX_VALUE);
        out.writeBytes("text");
        out.close();
        invalidText.setContent(bytesOut.toByteSequence());
        assertInvalidBody(invalidText);
        assertNull(invalidText.getText());
        assertNotNull(invalidText.toString());

        ActiveMQStreamMessage invalidStream = new ActiveMQStreamMessage();
        bytesOut = new ByteArrayOutputStream();
        out = new DataOutputStream(bytesOut);
        out.writeByte(MarshallingSupport.BIG_STRING_TYPE);
        out.writeInt(Integer.MAX_VALUE);
        out.close();
        invalidStream.setContent(bytesOut.toByteSequence());
        assertInvalidBody(invalidStream);
    }

    @Test
    public void testValidateWireFormatInfo() throws Exception {
        WireFormatInfo valid = ((OpenWireFormat) new OpenWireFormatFactory().createWireFormat()).getPreferedWireFormatInfo();
        valid.beforeMarshall(null);
        assertNotNull(valid.getMarshalledProperties());
        MarshallingValidationUtils.validateWireFormatInfo(valid);
        assertNotNull(valid.getMarshalledProperties());

        MarshallingValidationUtils.validateWireFormatInfo(new WireFormatInfo());

        WireFormatInfo invalid = new WireFormatInfo();
        invalid.setMarshalledProperties(mapWithValue(MarshallingSupport.LIST_TYPE, Integer.MAX_VALUE));
        try {
            MarshallingValidationUtils.validateWireFormatInfo(invalid);
            fail("Should have failed validation");
        } catch (IOException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("wire format info"));
            assertTrue(e.getMessage(), e.getMessage().contains(REMAINING_ERROR));
            assertTrue(String.valueOf(e.getCause()), e.getCause() instanceof EOFException);
        }
        // the invalid data is gone so nothing can unmarshal it later on
        assertNull(invalid.getMarshalledProperties());
        assertTrue(invalid.getProperties().isEmpty());
        assertNotNull(invalid.toString());

        WireFormatInfo deep = new WireFormatInfo();
        deep.setProperty("nested", nestedMaps(MarshallingValidationUtils.DEFAULT_MAX_DEPTH));
        deep.beforeMarshall(null);
        try {
            MarshallingValidationUtils.validateWireFormatInfo(deep);
            fail("Should have failed validation");
        } catch (IOException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("Max unmarshaling depth: 127 exceeded, depth: 128"));
        }
        assertNull(deep.getMarshalledProperties());
    }

    @Test
    public void testValidateCarriedMessages() throws Exception {
        // a valid message carried by an advisory like message is accepted
        ActiveMQMessage validCarried = new ActiveMQMessage();
        validCarried.setStringProperty("string", "value");
        validCarried.beforeMarshall(null);
        ActiveMQMessage advisory = new ActiveMQMessage();
        advisory.setDataStructure(validCarried);
        MarshallingValidationUtils.validateMessage(advisory);
        assertNotNull(validCarried.getMarshalledProperties());
        assertEquals("value", validCarried.getStringProperty("string"));

        // crafted messages carried directly and by the commands that can hold one
        for (int i = 0; i < 5; i++) {
            ActiveMQTextMessage crafted = new ActiveMQTextMessage();
            crafted.setMarshalledProperties(mapWithValue(MarshallingSupport.LIST_TYPE, Integer.MAX_VALUE));
            ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bytesOut);
            out.writeInt(Integer.MAX_VALUE);
            out.writeBytes("text");
            out.close();
            crafted.setContent(bytesOut.toByteSequence());

            DataStructure carried;
            switch (i) {
            case 0:
                carried = crafted;
                break;
            case 1:
                MessageDispatch dispatch = new MessageDispatch();
                dispatch.setMessage(crafted);
                carried = dispatch;
                break;
            case 2:
                carried = new DataResponse(crafted);
                break;
            case 3:
                carried = new DataArrayResponse(new DataStructure[] {null, new ActiveMQMessage(), crafted});
                break;
            default:
                carried = new RemoveInfo(crafted);
                break;
            }

            // the carrying message is invalid as well, what it carries must still be discarded
            ActiveMQTextMessage carrier = new ActiveMQTextMessage();
            carrier.setMarshalledProperties(mapWithValue(MarshallingSupport.BYTE_ARRAY_TYPE, Integer.MAX_VALUE));
            carrier.setDataStructure(carried);
            try {
                MarshallingValidationUtils.validateMessage(carrier);
                fail("Should have failed validation");
            } catch (MessageFormatException e) {
                assertTrue(e.getMessage(), e.getMessage().contains(REMAINING_ERROR));
            }
            assertNull(carrier.getMarshalledProperties());
            assertNull(crafted.getMarshalledProperties());
            assertNull(crafted.getContent());
            // nothing is left that unmarshals crafted data when the message is logged
            assertNotNull(carrier.toString());

            // a valid message carrying a crafted one is rejected
            crafted.setMarshalledProperties(mapWithValue(MarshallingSupport.MAP_TYPE, Integer.MAX_VALUE));
            ActiveMQMessage validCarrier = new ActiveMQMessage();
            validCarrier.setDataStructure(carried);
            try {
                MarshallingValidationUtils.validateMessage(validCarrier);
                fail("Should have failed validation");
            } catch (MessageFormatException e) {
                assertTrue(e.getMessage(), e.getMessage().contains(REMAINING_ERROR));
            }
            assertNull(crafted.getMarshalledProperties());
        }
    }

    @Test
    public void testTooManyCarriedStructures() throws Exception {
        // the carrying message is the top level, then up to 127 nested ones are allowed
        ActiveMQMessage chain = new ActiveMQMessage();
        ActiveMQMessage current = chain;
        for (int i = 0; i < MarshallingValidationUtils.DEFAULT_MAX_DEPTH; i++) {
            ActiveMQMessage next = new ActiveMQMessage();
            current.setDataStructure(next);
            current = next;
        }
        MarshallingValidationUtils.validateMessage(chain);
        current.setDataStructure(new ActiveMQMessage());
        assertTooManyCarriedStructures(chain);

        DataStructure[] array = new DataStructure[200];
        for (int i = 0; i < array.length; i++) {
            array[i] = new ActiveMQMessage();
        }
        ActiveMQMessage carrier = new ActiveMQMessage();
        carrier.setDataStructure(new DataArrayResponse(array));
        assertTooManyCarriedStructures(carrier);

        // a cycle can only be built locally but must not hang the validation
        ActiveMQMessage cyclic = new ActiveMQMessage();
        cyclic.setDataStructure(cyclic);
        assertTooManyCarriedStructures(cyclic);
    }

    private static void assertTooManyCarriedStructures(ActiveMQMessage message) {
        try {
            MarshallingValidationUtils.validateMessage(message);
            fail("Should have failed validation");
        } catch (MessageFormatException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("carries more than 127 nested data structures"));
        }
        // what was not validated is dropped
        assertNull(message.getDataStructure());
    }

    private static void assertInvalidBody(ActiveMQMessage message) {
        try {
            MarshallingValidationUtils.validateMessage(message);
            fail("Should have failed validation");
        } catch (MessageFormatException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("body"));
            assertTrue(e.getMessage(), e.getMessage().contains(REMAINING_ERROR));
        }
        assertNull(message.getContent());
    }

    private static void assertInvalidStream(byte type, int size, String error) throws IOException {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytesOut);
        MarshallingSupport.marshalInt(out, 1);
        out.writeByte(type);
        out.writeInt(size);
        out.writeBytes("abc");
        out.close();
        try {
            MarshallingValidationUtils.validatePrimitiveStream(bytesOut.toByteSequence());
            fail("Should have failed validation");
        } catch (IOException e) {
            assertEquals(error, e.getMessage());
        }
    }

    private static void assertInvalid(ByteSequence data, String error) {
        assertInvalid(data, MarshallingValidationUtils.DEFAULT_MAX_DEPTH, error);
    }

    private static void assertInvalid(ByteSequence data, int maxDepth, String error) {
        try {
            MarshallingValidationUtils.validatePrimitiveMap(data, maxDepth);
            fail("Should have failed validation");
        } catch (IOException e) {
            assertTrue(e.getMessage(), e.getMessage().contains(error));
        }
    }

    private static void assertInvalid(byte[] data, Class<? extends IOException> type, String error) {
        assertInvalid(new ByteSequence(data), type, error);
    }

    private static void assertInvalid(ByteSequence data, Class<? extends IOException> type, String error) {
        try {
            MarshallingValidationUtils.validatePrimitiveMap(data);
            fail("Should have failed validation");
        } catch (IOException e) {
            assertTrue(e.toString(), type.isInstance(e));
            if (error != null) {
                assertTrue(e.getMessage(), e.getMessage().contains(error));
            }
        }
    }

    // a map with a single entry of the given type and declared size that is followed by
    // only a few bytes of data
    private static ByteSequence mapWithValue(byte type, int size) throws IOException {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytesOut);
        out.writeInt(1);
        out.writeUTF("key");
        out.writeByte(type);
        out.writeInt(size);
        out.writeBytes("abc");
        out.close();
        return bytesOut.toByteSequence();
    }

    // the given number of maps nested below the top level map
    private static Map<String, Object> nestedMaps(int depth) {
        Map<String, Object> top = new HashMap<String, Object>();
        Map<String, Object> current = top;
        for (int i = 0; i < depth; i++) {
            Map<String, Object> next = new HashMap<String, Object>();
            current.put("k", next);
            current = next;
        }
        return top;
    }

    private static String bigString() {
        StringBuilder builder = new StringBuilder();
        while (builder.length() < Short.MAX_VALUE) {
            builder.append("\u03a9\u4e2dx");
        }
        return builder.toString();
    }

    private static ByteSequence marshal(Map<String, Object> map) throws IOException {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytesOut);
        MarshallingSupport.marshalPrimitiveMap(map, out);
        out.close();
        return bytesOut.toByteSequence();
    }

    private static DataInputStream input(ByteSequence data) {
        return new DataInputStream(new ByteArrayInputStream(data));
    }
}
