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

import io.github.espen7.tapio.cluster.MemberStatus;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * INTERNAL API：保留多数派分区、下线少数派分区的 SBR 策略。
 */
@InternalApi
public final class KeepMajority extends DowningStrategy {

    public KeepMajority(Optional<String> role) {
        super(role);
    }

    @Override
    protected Decision decide(
            List<Member> eligible,
            List<Member> reachableEligible,
            List<Member> unreachableEligible) {
        if (eligible.isEmpty()) {
            return Decision.DOWN_ALL;
        }
        if (reachableEligible.size() > unreachableEligible.size()) {
            return Decision.DOWN_UNREACHABLE;
        }
        if (reachableEligible.size() < unreachableEligible.size()) {
            return Decision.DOWN_REACHABLE;
        }
        Member lowest = eligible.stream().min(Member.ORDERING).orElse(null);
        return lowest != null && reachableEligible.contains(lowest)
                ? Decision.DOWN_UNREACHABLE
                : Decision.DOWN_REACHABLE;
    }

    @Override
    protected Decision decideMembershipChangeEdgeCase(Set<Member> members, Set<Member> unreachable) {
        List<Member> ms = new ArrayList<>();
        List<Member> thisSide = new ArrayList<>();
        List<Member> otherSide = new ArrayList<>();
        for (Member m : members) {
            if (m.status() == MemberStatus.Down || m.status() == MemberStatus.Exiting) {
                continue;
            }
            if (role().isPresent() && !m.hasRole(role().get())) {
                continue;
            }
            boolean isJoining = m.status() == MemberStatus.Joining || m.status() == MemberStatus.WeaklyUp;
            boolean isLeaving = m.status() == MemberStatus.Leaving;
            if (!isJoining && !isLeaving) {
                ms.add(m);
                if (!unreachable.contains(m)) {
                    thisSide.add(m);
                }
            }
            if (unreachable.contains(m)) {
                otherSide.add(m);
            }
        }
        if (ms.isEmpty()) {
            return Decision.DOWN_ALL;
        }
        if (thisSide.size() > otherSide.size()) {
            return Decision.DOWN_UNREACHABLE;
        }
        if (thisSide.size() < otherSide.size()) {
            return Decision.DOWN_REACHABLE;
        }
        Member lowest = ms.stream().min(Member.ORDERING).orElse(null);
        return lowest != null && thisSide.contains(lowest)
                ? Decision.DOWN_UNREACHABLE
                : Decision.DOWN_REACHABLE;
    }
}
