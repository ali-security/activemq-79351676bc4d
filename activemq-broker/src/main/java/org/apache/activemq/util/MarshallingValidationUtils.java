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

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayDeque;

import javax.jms.MessageFormatException;

import org.apache.activemq.command.ActiveMQMapMessage;
import org.apache.activemq.command.ActiveMQStreamMessage;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.apache.activemq.command.DataArrayResponse;
import org.apache.activemq.command.DataResponse;
import org.apache.activemq.command.DataStructure;
import org.apache.activemq.command.Message;
import org.apache.activemq.command.MessageDispatch;
import org.apache.activemq.command.RemoveInfo;
import org.apache.activemq.command.WireFormatInfo;

/**
 * Validates the encoded message properties and message bodies that
 * {@link MarshallingSupport} unmarshals before the broker accepts a message, and
 * the encoded properties of the {@link WireFormatInfo} a peer sends before the
 * wire format is negotiated.
 * <p>
 * The encoded data declares the size of maps, lists, byte arrays and strings up
 * front and {@link MarshallingSupport} allocates whatever is declared, so a small
 * crafted message could make the broker allocate huge maps, lists or arrays (or
 * recurse without bound) as soon as anything reads the properties or the body.
 * This walks the encoded data without allocating it and rejects any declared size
 * that is larger than the data that remains, negative sizes that can't be
 * allocated, nesting deeper than {@link #DEFAULT_MAX_DEPTH}, unknown types and
 * truncated data.
 * <p>
 * Compressed message bodies are not validated as their inflated size is not
 * known up front.
 *
 * @see <a href="https://www.cve.org/CVERecord?id=CVE-2026-53917">CVE-2026-53917</a>
 */
public final class MarshallingValidationUtils {

    /**
     * The max nesting depth of maps and lists in the encoded data.
     */
    public static final int DEFAULT_MAX_DEPTH = Byte.MAX_VALUE;

    private MarshallingValidationUtils() {
    }

    /**
     * Validates the marshalled properties and, when it is not compressed, the
     * marshalled body of map, text and stream messages. Messages carried by the
     * message, such as the message of an advisory, are validated as well since
     * they get unmarshaled along with it (for example when it is logged).
     * <p>
     * The invalid data is discarded from the message before the exception is
     * thrown so nothing that handles the rejected message afterwards (such as
     * logging it) can still unmarshal it.
     *
     * @param message the message to validate
     * @throws MessageFormatException if the marshalled data is not valid
     */
    public static void validateMessage(Message message) throws MessageFormatException {
        MessageFormatException error = null;
        ArrayDeque<DataStructure> pending = new ArrayDeque<DataStructure>();
        pending.add(message);
        int nested = -1;
        // keep going after an error so every invalid part is discarded
        while (!pending.isEmpty()) {
            DataStructure data = pending.removeFirst();
            if (++nested > DEFAULT_MAX_DEPTH) {
                // not everything the message carries was validated so drop all of it
                message.setDataStructure(null);
                throw new MessageFormatException("Message " + message.getMessageId() + " carries more than "
                    + DEFAULT_MAX_DEPTH + " nested data structures");
            }

            if (data instanceof Message) {
                MessageFormatException invalid = validateMarshalledData((Message) data);
                if (error == null) {
                    error = invalid;
                }
                addPending(pending, ((Message) data).getDataStructure());
            } else if (data instanceof MessageDispatch) {
                addPending(pending, ((MessageDispatch) data).getMessage());
            } else if (data instanceof DataResponse) {
                addPending(pending, ((DataResponse) data).getData());
            } else if (data instanceof DataArrayResponse) {
                DataStructure[] array = ((DataArrayResponse) data).getData();
                if (array != null) {
                    for (DataStructure element : array) {
                        addPending(pending, element);
                    }
                }
            } else if (data instanceof RemoveInfo) {
                addPending(pending, ((RemoveInfo) data).getObjectId());
            }
        }

        if (error != null) {
            throw error;
        }
    }

    /**
     * Validates the marshalled properties of a {@link WireFormatInfo}, which the
     * transport unmarshals while it negotiates the wire format with the peer before
     * the connection is established.
     * <p>
     * The invalid data is discarded from the info before the exception is thrown so
     * nothing that handles the rejected info afterwards (such as logging it) can
     * still unmarshal it.
     *
     * @param info the wire format info to validate
     * @throws IOException if the marshalled properties are not valid
     */
    public static void validateWireFormatInfo(WireFormatInfo info) throws IOException {
        try {
            validatePrimitiveMap(info.getMarshalledProperties());
        } catch (IOException e) {
            info.setMarshalledProperties(null);
            throw new IOException("Invalid marshalled properties of the wire format info: " + e.getMessage(), e);
        }
    }

    private static void addPending(ArrayDeque<DataStructure> pending, DataStructure data) {
        if (data != null) {
            pending.add(data);
        }
    }

    // Returns the error of the first invalid part after discarding every invalid part
    private static MessageFormatException validateMarshalledData(Message message) {
        MessageFormatException error = null;
        try {
            validatePrimitiveMap(message.getMarshalledProperties());
        } catch (IOException e) {
            message.setMarshalledProperties(null);
            error = createMessageFormatException("properties", message, e);
        }

        ByteSequence content = message.getContent();
        if (content == null || message.isCompressed()) {
            return error;
        }

        try {
            if (message instanceof ActiveMQMapMessage) {
                validatePrimitiveMap(content);
            } else if (message instanceof ActiveMQTextMessage) {
                validateUTF8(content);
            } else if (message instanceof ActiveMQStreamMessage) {
                validatePrimitiveStream(content);
            }
        } catch (IOException e) {
            message.setContent(null);
            if (error == null) {
                error = createMessageFormatException("body", message, e);
            }
        }
        return error;
    }

    /**
     * Validates a map encoded by {@link MarshallingSupport#marshalPrimitiveMap}.
     *
     * @param data the encoded map, nothing is validated when null
     * @throws IOException if the encoded map is not valid
     */
    public static void validatePrimitiveMap(ByteSequence data) throws IOException {
        validatePrimitiveMap(data, DEFAULT_MAX_DEPTH);
    }

    /**
     * Validates a map encoded by {@link MarshallingSupport#marshalPrimitiveMap}.
     *
     * @param data the encoded map, nothing is validated when null
     * @param maxDepth the max nesting depth of maps and lists
     * @throws IOException if the encoded map is not valid
     */
    public static void validatePrimitiveMap(ByteSequence data, int maxDepth) throws IOException {
        if (data != null) {
            validatePrimitiveMap(createDataInput(data), false, maxDepth, 0);
        }
    }

    /**
     * Validates a string encoded by {@link MarshallingSupport#writeUTF8}, as used for
     * the body of text messages.
     *
     * @param data the encoded string, nothing is validated when null
     * @throws IOException if the encoded string is not valid
     */
    public static void validateUTF8(ByteSequence data) throws IOException {
        if (data != null) {
            DataInputStream in = createDataInput(data);
            int length = in.readInt();
            // a negative length is read as a null string
            if (length > -1) {
                validateBufferSize(in, length);
            }
        }
    }

    /**
     * Validates a sequence of encoded primitives, as used for the body of stream
     * messages.
     *
     * @param data the encoded primitives, nothing is validated when null
     * @throws IOException if the encoded primitives are not valid
     */
    public static void validatePrimitiveStream(ByteSequence data) throws IOException {
        if (data != null) {
            DataInputStream in = createDataInput(data);
            while (in.available() > 0) {
                validatePrimitive(in, true, DEFAULT_MAX_DEPTH, 0);
            }
        }
    }

    private static void validatePrimitiveMap(DataInputStream in, boolean force, int maxDepth, int currentDepth) throws IOException {
        // increment after validation, so future calls get the incremented depth
        validateDepth(maxDepth, currentDepth++);

        int size = in.readInt();
        // a negative size is read as a null map
        if (size < 0) {
            return;
        }
        // every entry takes at least one byte so the number of entries can't be
        // larger than the remaining bytes
        validateBufferSize(in, size);
        for (int i = 0; i < size; i++) {
            skipFully(in, validateBufferSize(in, in.readUnsignedShort()));
            validatePrimitive(in, force, maxDepth, currentDepth);
        }
    }

    private static void validatePrimitiveList(DataInputStream in, int maxDepth, int currentDepth) throws IOException {
        // increment after validation, so future calls get the incremented depth
        validateDepth(maxDepth, currentDepth++);

        // every element takes at least one byte so the number of elements can't be
        // larger than the remaining bytes
        int size = validateLength(in, in.readInt());
        while (size-- > 0) {
            validatePrimitive(in, true, maxDepth, currentDepth);
        }
    }

    private static void validatePrimitive(DataInputStream in, boolean force, int maxDepth, int currentDepth) throws IOException {
        byte type = in.readByte();
        switch (type) {
        case MarshallingSupport.NULL:
            break;
        case MarshallingSupport.BOOLEAN_TYPE:
        case MarshallingSupport.BYTE_TYPE:
            skipFully(in, 1);
            break;
        case MarshallingSupport.CHAR_TYPE:
        case MarshallingSupport.SHORT_TYPE:
            skipFully(in, 2);
            break;
        case MarshallingSupport.INTEGER_TYPE:
        case MarshallingSupport.FLOAT_TYPE:
            skipFully(in, 4);
            break;
        case MarshallingSupport.LONG_TYPE:
        case MarshallingSupport.DOUBLE_TYPE:
            skipFully(in, 8);
            break;
        case MarshallingSupport.BYTE_ARRAY_TYPE:
            skipFully(in, validateLength(in, in.readInt()));
            break;
        case MarshallingSupport.STRING_TYPE:
            skipFully(in, validateBufferSize(in, in.readUnsignedShort()));
            break;
        case MarshallingSupport.BIG_STRING_TYPE: {
            int length = in.readInt();
            // force flag means it is read as a String where a negative length is
            // read as null, otherwise it is read as a Buffer of the given length
            if (!force || length > -1) {
                skipFully(in, validateLength(in, length));
            }
            break;
        }
        case MarshallingSupport.MAP_TYPE:
            validatePrimitiveMap(in, true, maxDepth, currentDepth);
            break;
        case MarshallingSupport.LIST_TYPE:
            validatePrimitiveList(in, maxDepth, currentDepth);
            break;
        default:
            throw new IOException("Unknown primitive type: " + type);
        }
    }

    private static DataInputStream createDataInput(ByteSequence data) {
        return new DataInputStream(new ByteArrayInputStream(data));
    }

    private static int validateLength(DataInputStream in, int size) throws IOException {
        if (size < 0) {
            throw new IOException("Invalid negative size: " + size);
        }
        return validateBufferSize(in, size);
    }

    private static int validateBufferSize(DataInputStream in, int size) throws IOException {
        // The size should never be more than what is remaining to read
        if (size > in.available()) {
            throw new EOFException("Read is greater than remaining available data in the stream");
        }
        return size;
    }

    private static void validateDepth(int maxDepth, int currentDepth) throws IOException {
        if (currentDepth > maxDepth) {
            throw new IOException("Max unmarshaling depth: " + maxDepth + " exceeded, depth: " + currentDepth);
        }
    }

    private static void skipFully(DataInputStream in, int length) throws IOException {
        if (in.skipBytes(length) != length) {
            throw new EOFException("Unexpected end of the marshalled data");
        }
    }

    private static MessageFormatException createMessageFormatException(String part, Message message, IOException cause) {
        MessageFormatException e = new MessageFormatException(
            "Invalid marshalled message " + part + " of message " + message.getMessageId() + ": " + cause.getMessage());
        e.setLinkedException(cause);
        e.initCause(cause);
        return e;
    }
}
