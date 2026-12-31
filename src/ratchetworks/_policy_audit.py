"""Declaration-bound scheduled policy observations, with no predicate replay.

The trusted runtime observes predicates. Replay verifies that recorded active
rule identities are possible under the immutable declaration, include every
matching unconditional rule, and imply the recorded permission. It cannot
prove external predicate truth or authenticate a completely rewritten history.
"""
from dataclasses import dataclass
import math
from .policy import selector


@dataclass(frozen=True, slots=True)
class Authorization:
    allowed: bool
    requirement: str | None = None
    local_prohibition: bool = False


COMPATIBILITY = Authorization(True)


def policy_observation(policy, node, fact):
    if (type(fact) is not dict or set(fact)-{'utc'} != {'allowed','reason','rules'}
            or type(fact['allowed']) is not bool or type(fact['rules']) is not list
            or ('utc' in fact and (type(fact['utc']) not in (int,float) or not math.isfinite(fact['utc'])))):
        raise ValueError('invalid recorded policy observation')
    if policy is None:
        if {k:v for k,v in fact.items() if k!='utc'} != {'allowed':True,'reason':'compatibility','rules':[]}:
            raise ValueError('policy observation differs from compatibility declaration')
        return COMPATIBILITY
    scopes=policy['refusal_scopes']
    if type(scopes) is not list or len(scopes)!=len(policy['rules']):
        raise ValueError('invalid scheduled policy declaration')
    # Same declaration order as Policy.evaluate; explicit rules retain order.
    rules=[(s,'permit',None,None,'global') for s in sorted(policy['permits'])]
    rules.extend((s,'prohibit',None,None,'global') for s in sorted(policy['prohibits']))
    rules.extend((s,'approval',req,None,'global') for s,req in sorted(policy['approvals'].items()))
    rules.extend((r[0],r[1],r[2],r[4],scope) for r,scope in zip(policy['rules'],scopes,strict=True))
    def matching(rule):
        kind,name=selector(rule[0])
        if kind=='effect':return name in node['effects']
        return node[kind]==name
    selected=[]
    previous=-1
    for raw in fact['rules']:
        if type(raw) is not str or not raw.isascii() or not raw.isdecimal() or len(raw) > len(str(len(rules) - 1)):
            raise ValueError('invalid active policy rule identity')
        i=int(raw)
        if str(i)!=raw or i<=previous or i>=len(rules) or not matching(rules[i]):
            raise ValueError('active policy rule differs from declared operation')
        selected.append(i);previous=i
    if any(i not in selected for i,r in enumerate(rules) if r[3] is None and matching(r)):
        raise ValueError('recorded policy omits mandatory matching rule')
    active=[rules[i] for i in selected]
    grants=[selector(r[0]) for r in active if r[1]=='permit']
    denied=[r for r in active if r[1]=='prohibit']
    effects=set(node['effects'])
    permitted=any(k in ('node','action') for k,_ in grants) or bool(effects and effects<={n for k,n in grants if k=='effect'})
    allowed=permitted and not denied
    if fact['allowed'] is not bool(allowed) or fact['reason']!=('permitted' if allowed else 'policy_denied'):
        raise ValueError('recorded policy outcome contradicts active declaration')
    if not allowed:
        return Authorization(False,local_prohibition=bool(permitted and denied and all(r[4]=='local' for r in denied)))
    needs={r[2] for r in active if r[1]=='approval'}
    if len(needs)>1 or (needs and semantic_family(node)=='Gate'):
        raise ValueError('recorded policy permits unsupported approval requirement')
    return Authorization(True,next(iter(needs),None))


def require_allowed(authority, *, control=False):
    if authority is None or not authority.allowed or (control and authority.requirement is not None):
        raise ValueError('scheduled operation lacks declared policy permission')
    return authority


def layered_observation(manifest, node, fact, run_id):
    """Verify the recorded intersection, without evaluating any predicate."""
    inherited = manifest.get('inherited_policies')
    if not inherited:
        return policy_observation(manifest.get('policy'),node,fact)
    if (not run_id.startswith('rw16:child:') or type(inherited) is not list
            or set(fact)-{'utc'} != {'allowed','reason','rules','layers'}):
        raise ValueError('invalid layered observation')
    local = manifest.get('policy')
    declarations = ([local] if local is not None else []) + inherited
    observations = fact['layers']
    if (type(observations) is not list or len(observations) != len(declarations)
            or len({r['layer'] for r in observations}) != len(declarations)
            or fact['rules'] != (observations[0]['rules'] if local is not None else [])):
        raise ValueError('wrong policy layers')
    checks = []
    for i,(declaration, row) in enumerate(zip(declarations,observations,strict=True)):
        here = i==0 and local is not None
        if here != (row['layer']==run_id) or set(row) != {'layer','rules','allowed','requirement'}:
            raise ValueError('wrong policy layer subject')
        subject = node if here else dict(node,node=run_id+'/'+node['node'])
        observed = dict(rules=row['rules'], allowed=row['allowed'],
                        reason='permitted' if row['allowed'] else 'policy_denied')
        result = policy_observation(declaration,subject,observed)
        if result.requirement != row['requirement']:
            raise ValueError('layer requirement changed')
        checks.append(result)
    needs = {r.requirement for r in checks if r.requirement is not None}
    denied = [r for r in checks if not r.allowed]
    if (len(needs)>1 or fact['allowed'] is not (not denied)
            or fact['reason'] != ('policy_denied' if denied else 'permitted')):
        raise ValueError('wrong policy intersection')
    if denied:
        return Authorization(False,local_prohibition=all(r.local_prohibition for r in denied))
    return Authorization(True,next(iter(needs),None))


def semantic_family(node):
    """Resolve a frozen semantic shape without changing the declared class or action."""
    kind = node['kind']
    markers = node.keys() & {'schedule', 'fn', 'binding', 'session', 'prompt', 'label',
                             'subject', 'input', 'output', 'configuration', 'continuation_port'}
    shapes = {'Route': {'continuation_port'}, 'Schedule': {'schedule'}, 'Return': set(), 'Gate': {'label', 'subject'},
              'Function': {'input', 'output', 'fn'}, 'Agent': {'input', 'output', 'binding', 'session', 'prompt'}}
    if 'fn' in markers:
        markers.discard('configuration')
    family = next((k for k, fields in shapes.items() if fields == markers), None)
    if (type(kind) is not str or not kind.strip() or family is None
            or (kind in shapes or family in ('Schedule', 'Return', 'Route')) and family != kind):
        raise ValueError('invalid manifest action family')
    if family == "Route":
        from .nodes.route import Route
        Route(node["continuation_port"])
    return family
