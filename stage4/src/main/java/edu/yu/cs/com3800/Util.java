package edu.yu.cs.com3800;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.nio.ByteBuffer;

public class Util {

    /**
     * The fixed part of a Message's network payload, in bytes: 2 for the message type,
     * 8 for the request ID, 1 for the error flag, 4+4 for the sender's port and host-name
     * length, 4+4 for the receiver's, and 4 for the content length. The three variable-length
     * fields - sender host name, receiver host name, message contents - follow.
     * See {@link Message#getNetworkPayload()}, which builds the layout this method parses.
     */
    private static final int MESSAGE_FIXED_HEADER_BYTES = 31;

    /**
     * Offset, within a Message payload, of the 4-byte sender host-name length. Everything
     * before it (2 + 8 + 1 + 4) is fixed-width, so reading this many bytes is always safe.
     */
    private static final int SENDER_HOST_LENGTH_OFFSET = 15;

    /**
     * Read exactly one {@link Message} off a TCP stream, blocking until every one of its bytes
     * has arrived.
     *
     * <h2>Why this method exists - this is an important lesson</h2>
     *
     * <p>TCP is a byte <b>stream</b>, not a sequence of messages. The network is free to split
     * one call to {@code write()} across several IP packets and to deliver them milliseconds
     * apart, and it is equally free to coalesce several writes into one segment. <b>There is no
     * such thing as "receiving a message" at the socket layer.</b> A message boundary exists
     * only because your protocol puts one there, and only your code can find it again.</p>
     *
     * <p>The tempting way to write this method is:</p>
     * <pre>    while (in.available() &gt; 0) { ...read... }   // WRONG</pre>
     * <p>{@code available()} reports how many bytes can be read <i>right now without blocking</i>.
     * It says nothing at all about how many bytes are still in flight. If the sender writes a
     * 40 KB message and the first segment carrying 1 460 bytes of it has arrived, that loop
     * happily reads 1 460 bytes, sees {@code available() == 0}, and returns a truncated message.
     * The bug is invisible on small payloads on loopback, which is exactly why it survives
     * testing and then appears the first time a student submits a large source file.</p>
     *
     * <p>The fix is <b>framing</b>: the payload is self-describing, so read the length fields
     * first and then read precisely that many bytes, looping until you have them all. That is
     * what this method does, and it is what every real wire protocol - HTTP's Content-Length,
     * Protobuf's varint prefix, ZooKeeper's jute framing - does too.</p>
     *
     * <p>Note also the second half of the same lesson, in {@link #readExactly}: a single call to
     * {@code InputStream.read(byte[], int, int)} is permitted to return <i>fewer</i> bytes than
     * you asked for, even when more are coming. Any code that treats one {@code read()} as "the
     * whole thing" is broken for the same underlying reason.</p>
     *
     * @param in the input stream of a connected socket
     * @return the exact network payload of one Message, suitable for {@code new Message(bytes)}
     * @throws EOFException if the peer closed the connection part-way through a message
     * @throws IOException  on any other I/O failure, including a read timeout
     */
    public static byte[] readMessageBytes(InputStream in) throws IOException {
        ByteArrayOutputStream payload = new ByteArrayOutputStream(MESSAGE_FIXED_HEADER_BYTES);

        //Everything up to and including the sender host-name length is fixed-width.
        byte[] prefix = readExactly(in, SENDER_HOST_LENGTH_OFFSET + 4);
        payload.write(prefix);
        int senderHostLength = ByteBuffer.wrap(prefix, SENDER_HOST_LENGTH_OFFSET, 4).getInt();
        payload.write(readExactly(in, checkLength(senderHostLength, "sender host name")));

        //Next: the receiver's port (4 bytes) and the receiver host-name length (4 bytes).
        byte[] receiverPortAndHostLength = readExactly(in, 8);
        payload.write(receiverPortAndHostLength);
        int receiverHostLength = ByteBuffer.wrap(receiverPortAndHostLength, 4, 4).getInt();
        payload.write(readExactly(in, checkLength(receiverHostLength, "receiver host name")));

        //Finally: the content length (4 bytes) and that many bytes of content.
        byte[] contentLengthBytes = readExactly(in, 4);
        payload.write(contentLengthBytes);
        int contentLength = ByteBuffer.wrap(contentLengthBytes).getInt();
        payload.write(readExactly(in, checkLength(contentLength, "message content")));

        return payload.toByteArray();
    }

    /**
     * Read exactly {@code count} bytes, looping until they have all arrived.
     *
     * <p>{@code InputStream.read(byte[], int, int)} may return fewer bytes than requested at any
     * time; it returns -1 only at end of stream. The loop below is the standard "read fully"
     * idiom. {@code InputStream.readNBytes(int)} does the same thing for you - it is spelled out
     * here so that the behaviour being relied on is visible.</p>
     */
    private static byte[] readExactly(InputStream in, int count) throws IOException {
        byte[] data = new byte[count];
        int alreadyRead = 0;
        while (alreadyRead < count) {
            int justRead = in.read(data, alreadyRead, count - alreadyRead);
            if (justRead < 0) {
                throw new EOFException("connection closed after " + alreadyRead + " of " + count + " expected bytes");
            }
            alreadyRead += justRead;
        }
        return data;
    }

    /**
     * Guard against a length field that could not have been written by {@link Message}. A
     * negative or absurd length here means the stream is not positioned at the start of a
     * Message - usually because something else on the connection consumed part of one - and
     * failing loudly beats allocating a two-gigabyte array.
     */
    private static int checkLength(int length, String fieldName) throws IOException {
        if (length < 0 || length > 100 * 1024 * 1024) {
            throw new IOException("implausible " + fieldName + " length (" + length
                    + ") read from the network; the stream is not aligned to a Message boundary");
        }
        return length;
    }

    /**
     * Read a <b>bounded</b> stream to its end.
     *
     * <p>Use this for a stream that really does end, such as the body of an HTTP request
     * obtained from {@code HttpExchange.getRequestBody()}: the HTTP server knows the body's
     * length, so the stream reports end-of-stream when the body is done.</p>
     *
     * <p><b>Do not use this on a socket</b> whose connection stays open for a reply - our TCP
     * connections all do - because end-of-stream never comes and this will block forever. Read
     * Messages off a socket with {@link #readMessageBytes(InputStream)} instead.</p>
     */
    public static byte[] readAllBytes(InputStream in) throws IOException {
        return in.readAllBytes();
    }

    public static Thread startAsDaemon(Runnable run, String name) {
        Thread thread = new Thread(run, name);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    public static String getStackTrace(Exception e){
        ByteArrayOutputStream bas = new ByteArrayOutputStream();
        PrintStream myErr = new PrintStream(bas,true);
        e.printStackTrace(myErr);
        myErr.flush();
        myErr.close();
        return bas.toString();
    }
}
