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
package io.github.espen7.tapio.cluster.sbr;

import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.cluster.Member;

import java.util.List;
import java.util.Optional;

/**
 * INTERNAL API：基于固定法定人数（quorum-size）裁决的 SBR 策略。
 */
@InternalApi
public final class StaticQuorum extends DowningStrategy {

    private final int size;

    public StaticQuorum(int size, Optional<String> role) {
        super(role);
        if (size < 1) {
            throw new IllegalArgumentException("quorum-size must be >= 1, got " + size);
        }
        this.size = size;
    }

    public int quorumSize() {
        return size;
    }

    public boolean isTooManyMembers(int eligibleSize) {
        return eligibleSize > size * 2 - 1;
    }

    @Override
    protected Decision decide(
            List<Member> eligible,
            List<Member> reachableEligible,
            List<Member> unreachableEligible) {
        if (isTooManyMembers(eligible.size())) {
            return Decision.DOWN_ALL;
        }
        return reachableEligible.size() >= size
                ? Decision.DOWN_UNREACHABLE
                : Decision.DOWN_REACHABLE;
    }
}
