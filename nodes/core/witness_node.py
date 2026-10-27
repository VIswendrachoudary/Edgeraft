"""
core/witness_node.py
────────────────────
WitnessNode — a resource-constrained variant of the EdgeRaft Node.

A witness participates in quorum voting but never seeks leadership
and never maintains a full copy of the replicated log.  This is
valuable when a cluster includes very low-battery or low-storage
edge devices that can still safely contribute to fault-tolerance
without the overhead of full log replication.

Voting policy
─────────────
A witness grants its vote to the candidate with the highest
composite resource score (battery × RAM), provided that score
clears the cluster's minimum candidacy thresholds.  This biases
leadership toward the most capable full node, complementing the
Resource-Weighted Election Timeout on the candidate side.
"""

from core.node import Node, NodeState


class WitnessNode(Node):
    """
    Witness variant: votes in elections but never becomes a candidate.
    Suitable for nodes with critically low storage or battery.
    """

    def __init__(self, node_id: str, network, battery_pct: int = 100, ram_available_kb: int = 1024):
        super().__init__(node_id, network, battery_pct, ram_available_kb)
        self.logger.name = f"WitnessNode-{self.node_id}"

        # Witnesses track the best candidate seen in the current term so that
        # they can grant their single vote to the highest-resource candidate.
        self._best_candidate_score: int = -1
        self._best_candidate_id: str | None = None

    def can_become_candidate(self) -> bool:
        """Witnesses never initiate elections."""
        return False

    async def handle_request_vote(self, sender_id: str, msg: dict):
        candidate_id       = msg.get("candidateId")
        candidate_term     = msg.get("term")
        candidate_battery  = msg.get("batteryPct",    100)
        candidate_score    = msg.get("resourceScore",  0)
        candidate_last_idx = msg.get("lastLogIndex",  -1)
        candidate_last_term= msg.get("lastLogTerm",    0)

        vote_granted = False

        if candidate_term >= self.current_term:
            # Only consider candidates that clear the minimum resource bar
            if candidate_battery >= self.CANDIDATE_BATTERY_THRESHOLD:
                # Reset tracking when a new term begins
                if candidate_term > self.current_term or self.voted_for is None:
                    self._best_candidate_score = -1
                    self._best_candidate_id    = None

                # Prefer the candidate with the highest resource score
                if candidate_score > self._best_candidate_score:
                    # Log up-to-date safety check
                    my_last_term  = self.last_log_term()
                    my_last_index = self.last_log_index()
                    log_ok = (
                        candidate_last_term > my_last_term
                        or (candidate_last_term == my_last_term
                            and candidate_last_idx >= my_last_index)
                    )
                    if log_ok and (self.voted_for is None or self.voted_for == candidate_id):
                        self._best_candidate_score = candidate_score
                        self._best_candidate_id    = candidate_id
                        vote_granted               = True
                        self.voted_for             = candidate_id
                        self.reset_election_timeout()
                        self.metrics.votes_granted += 1
            else:
                self.logger.warning(
                    f"Witness rejected vote for {candidate_id} — "
                    f"battery {candidate_battery}% below threshold"
                )

        response = {
            "type":       "RequestVoteResponse",
            "term":       self.current_term,
            "voteGranted": vote_granted,
            "target_id":  sender_id,
        }
        await self.network.send_message(self.node_id, sender_id, response)
