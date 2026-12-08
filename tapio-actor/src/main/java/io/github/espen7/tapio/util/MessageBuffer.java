/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * license agreements; and to You under the Apache License, version 2.0:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.espen7.tapio.util;

import io.github.espen7.tapio.actor.ActorRef;
import io.github.espen7.tapio.annotation.InternalApi;

import java.util.ArrayList;
import java.util.List;
import java.util.function.BiConsumer;
import java.util.function.BiPredicate;

/**
 * 供 Actor 内部缓冲消息使用的非线程安全可变消息缓冲区。
 */
public final class MessageBuffer {

    private static final class Node {
        private Node next;
        private final Object message;
        private final ActorRef ref;

        private Node(Node next, Object message, ActorRef ref) {
            this.next = next;
            this.message = message;
            this.ref = ref;
        }

        private void apply(BiConsumer<Object, ActorRef> f) {
            f.accept(message, ref);
        }

        @Override
        public String toString() {
            return "Node(" + message + "," + ref + ")";
        }
    }

    /**
     * 创建一个空消息缓冲区。
     *
     * @return 新的空缓冲区实例
     */
    public static MessageBuffer empty() {
        return new MessageBuffer(null, null);
    }

    private Node head;
    private Node tail;
    private int size;

    private MessageBuffer(Node head, Node tail) {
        this.head = head;
        this.tail = tail;
        this.size = (head == null) ? 0 : 1;
    }

    /**
     * 判断缓冲区是否为空。
     *
     * @return 若为空返回 {@code true}
     */
    public boolean isEmpty() {
        return head == null;
    }

    /**
     * 判断缓冲区是否非空。
     *
     * @return 若非空返回 {@code true}
     */
    public boolean nonEmpty() {
        return !isEmpty();
    }

    /**
     * 返回缓冲区中当前消息条数。
     *
     * @return 消息条数
     */
    public int size() {
        return size;
    }

    /**
     * 向缓冲区尾部追加一条消息及其发送者。
     *
     * @param message 消息对象
     * @param ref 发送者引用
     * @return 当前缓冲区实例
     */
    public MessageBuffer append(Object message, ActorRef ref) {
        Node node = new Node(null, message, ref);
        if (isEmpty()) {
            head = node;
            tail = node;
        } else {
            tail.next = node;
            tail = node;
        }
        size += 1;
        return this;
    }

    /**
     * 移除缓冲区头部的第一条消息。
     */
    public void dropHead() {
        if (nonEmpty()) {
            head = head.next;
            size -= 1;
            if (isEmpty()) {
                tail = null;
            }
        }
    }

    /**
     * 返回缓冲区头部第一条消息（为空时返回 {@code null}）。
     *
     * @return 首条消息，若为空则返回 {@code null}
     */
    public Object headMessage() {
        return nonEmpty() ? head.message : null;
    }

    /**
     * 返回缓冲区头部第一条消息对应的发送者引用（为空时返回 {@code null}）。
     *
     * @return 首条消息发送者，若为空则返回 {@code null}
     */
    public ActorRef headRef() {
        return nonEmpty() ? head.ref : null;
    }

    /**
     * 按先进先出顺序遍历缓冲区中全部消息。
     *
     * @param f 处理每条消息和发送者的消费函数
     */
    public void forEach(BiConsumer<Object, ActorRef> f) {
        Node node = head;
        while (node != null) {
            node.apply(f);
            node = node.next;
        }
    }

    /**
     * INTERNAL API：按谓词过滤并原地重建缓冲区链表。
     *
     * @param p 命中时将被移除的过滤谓词
     */
    @InternalApi
    public void filterNot(BiPredicate<Object, ActorRef> p) {
        List<Node> result = new ArrayList<>();
        Node node = head;
        while (node != null) {
            if (!p.test(node.message, node.ref)) {
                result.add(node);
            }
            node = node.next;
        }
        size = result.size();
        if (size == 0) {
            head = null;
            tail = null;
        } else if (size == 1) {
            head = result.getFirst();
            tail = head;
            tail.next = null;
        } else {
            head = result.getFirst();
            tail = result.getLast();
            tail.next = null;
            for (int i = 0; i < result.size(); i++) {
                Node current = result.get(i);
                if (current != tail) {
                    current.next = result.get(i + 1);
                }
            }
        }
    }
}
