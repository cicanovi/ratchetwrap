"""Scheduled request/decision lifecycle derived from acknowledged facts.

No policy, callbacks or clock sampling during replay. This supplements the
immutable ordered subject/capture checks; it is not an external signature.
"""


from ._policy_audit import require_allowed, semantic_family


class ApprovalAudit:
    def __init__(self):
        self.request = None
        self.decision = None
        self.consumed = None
        self.consumed_requirement = None
        self.events = []
        self.new_requests = {}

    def admit_request(self, request):
        self.new_requests[request['request_id']] = {
            k: request[k] for k in ('run_id', 'request_id', 'operation_id', 'node',
                                    'purpose', 'required_by', 'subject_digest', 'expires_at')}

    def event(self, kind, operation, data, authority):
        self.events.append((kind, operation, data, authority))

    def finish(self, active, nodes, operations):
        for kind, operation, data, authority in self.events:
            if kind == 'turn.admitted':
                if self.request is not None:
                    raise ValueError('new turn with outstanding approval')
                self.consumed = None
                self.consumed_requirement = None
                continue
            if kind in ('chart.event_processed', 'operation.dispatched'):
                node = nodes[operations[operation]]
                gate = semantic_family(node) == 'Gate'
                consumed = self.consumed
                if self.request is not None:
                    raise ValueError('progression with outstanding approval')
                if kind == 'operation.dispatched':
                    need = require_allowed(authority).requirement
                    if (gate or (need is not None and (consumed != (operation, 'operational', 'approved')
                                or self.consumed_requirement != need))
                            or (need is None and consumed is not None)):
                        raise ValueError('dispatch lacks operational consent')
                elif gate and (data['event'] in ('approved', 'rejected', 'expired') or consumed is not None):
                    if consumed != (operation, 'procedural', data['event']):
                        raise ValueError('Gate choice differs from consumed procedural consent')
                continue
            identity = data['request_id']
            if kind == 'approval.requested':
                req = self.new_requests.pop(identity, None)
                if (self.request is not None or req is None or self.consumed is not None
                        or req['operation_id'] != operation or req['node'] != operations.get(operation)
                        or req['purpose'] != data['purpose'] or req['required_by'] != data['required_by']):
                    raise ValueError('request lacks exact admitted approval event')
                allowed = require_allowed(authority)
                node_kind = semantic_family(nodes[req['node']])
                if req['purpose'] == 'operational' and allowed.requirement != req['required_by']:
                    raise ValueError('operational request lacks declared policy requirement')
                if ((node_kind == 'Gate' and req['purpose'] != 'procedural')
                        or (node_kind in ('Function', 'Agent') and req['purpose'] != 'operational')
                        or node_kind not in ('Gate', 'Function', 'Agent')):
                    raise ValueError('request purpose differs from declared action')
                self.request = req
                self.decision = None
                continue
            req = self.request
            if req is None or req['request_id'] != identity or req['operation_id'] != operation:
                raise ValueError('approval event lacks exact outstanding request')
            if kind != 'approval.consumed' and data['purpose'] != req['purpose']:
                raise ValueError('approval event purpose mismatch')
            if kind == 'approval.decided':
                if (self.decision is not None or type(data['approved']) is not bool
                        or data['source'] not in ('manual', 'automatic', 'unspecified')):
                    raise ValueError('invalid or repeated approval decision')
                self.decision = {k: req[k] for k in ('run_id', 'request_id', 'operation_id', 'purpose', 'subject_digest')}
                self.decision.update(approved=data['approved'], source=data['source'])
                continue
            if kind == 'approval.consumed':
                allowed = require_allowed(authority)
                if req['purpose'] == 'operational' and allowed.requirement != req['required_by']:
                    raise ValueError('operational consumption lacks current policy requirement')
                decision = self.decision
                disposition = data['disposition']
                if (disposition not in ('approved', 'rejected', 'expired')
                        or (decision is None and (disposition != 'expired' or 'source' in data))
                        or (decision is not None and (data.get('source') != decision['source']
                            or (disposition == 'approved' and not decision['approved'])
                            or (disposition in ('rejected', 'expired') and decision['approved'] != (disposition == 'expired'))))):
                    raise ValueError('consumption differs from exact approval decision')
                if disposition == 'expired' and active['clock']['lower'] < req['expires_at']:
                    raise ValueError('approval expiry lacks acknowledged lower clock bound')
                self.consumed = (operation, req['purpose'], disposition)
                self.consumed_requirement = req['required_by']
            self.request = self.decision = None
        current = active['request']
        if (self.new_requests or (current is None) != (self.request is None)
                or (current is not None and (any(current[k] != v for k, v in self.request.items())
                    or current['operation_id'] != active['activation_id'] or active['phase'] != 'prepared'))):
            raise ValueError('approval request root differs from acknowledged facts')
        decision = active['decision']
        if decision != self.decision or (decision is not None and type(decision['approved']) is not bool):
            raise ValueError('approval decision root differs from acknowledged facts')
        if active['phase'] == 'event' and active['node'] in nodes and semantic_family(nodes[active['node']]) == 'Gate':
            event = active['event']
            if event in ('approved', 'rejected', 'expired') or self.consumed is not None:
                if self.consumed != (active['activation_id'], 'procedural', event):
                    raise ValueError('Gate pending event differs from consumed procedural consent')
        self.events.clear()
