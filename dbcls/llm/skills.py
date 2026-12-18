"""Skills: named jobs a plugin teaches the chat, run with ``/name`` in a new agent.

A skill is a set of instructions under a name.  The user types ``/review
especially the dates`` into the request pane (or runs ``.LLM "/review …"`` from
the editor), and the job is carried out by a *new* agent: it starts with an
empty context — the system prompt, the skill's instructions and the user's
words — and has every tool the main one has.  Nothing of the conversation so
far reaches it unless the skill asks for a briefing, in which case the main
agent writes down, once, what from that conversation matters for the job.

That split is the point.  A review done by the agent that wrote the query
defends the query; one done by an agent that has only been handed the query and
the facts looks at it afresh.  And a long conversation does not have to be paid
for again by a job that needs three sentences of it.

This module knows nothing about the window or the endpoint: it is the registry
and the text of the messages the two agents exchange.  The run itself lives in
:mod:`dbcls.llm.chat`.
"""
import re
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Tuple, Union

#: ``/name`` at the very start of a request, followed by a space or nothing.
#: A path (``/tmp/x.csv``) or a comment (``/* … */``) does not match: after the
#: name comes something that is neither.
INVOCATION_RE = re.compile(r'^/([A-Za-z][A-Za-z0-9_-]*)(?:\s+(.*))?$', re.DOTALL)

NAME_RE = re.compile(r'^[a-z][a-z0-9_-]*$')


@dataclass
class Skill:
    """One skill, as a plugin registered it (see ``PluginAPI.add_llm_skill``)."""

    name: str
    #: One line for the palette and the list of skills.
    description: str
    #: What the new agent is told to do: text, or ``func(arguments) -> text``
    #: for a skill that builds its instructions from what the user typed.
    instructions: Union[str, Callable[[str], str]]
    #: How the arguments are spelled in the list — ``[description]``.
    argument_hint: str = ''
    #: Have the main agent brief the new one from the conversation so far.
    #: True, or text saying what the briefing should carry ("the tables and
    #: the date columns the user named").  False: the new agent gets nothing
    #: of the conversation.
    briefing: Union[bool, str] = False

    @property
    def usage(self) -> str:
        """``/review [description]`` — how the skill is called."""
        return f'/{self.name} {self.argument_hint}'.rstrip()

    def instructions_for(self, arguments: str) -> str:
        if callable(self.instructions):
            return str(self.instructions(arguments))
        return str(self.instructions)


class SkillRegistry:
    """The skills this installation has.  Plugins add to it through
    ``PluginAPI.add_llm_skill``; the chat reads it on every request, so a
    skill added while the editor runs works at once."""

    def __init__(self) -> None:
        self._skills: Dict[str, Skill] = {}

    def add(self, name: str, description: str, instructions,
            argument_hint: str = '', briefing: Union[bool, str] = False) -> Skill:
        name = str(name).lstrip('/').lower()
        if not NAME_RE.match(name):
            raise ValueError(
                f'{name!r} is not a skill name: a letter, then letters, digits, '
                '"-" or "_" — it is typed as /name')
        if not callable(instructions) and not str(instructions).strip():
            raise ValueError(f'skill /{name} has no instructions')
        skill = Skill(name=name, description=str(description),
                      instructions=instructions,
                      argument_hint=str(argument_hint or ''), briefing=briefing)
        self._skills[name] = skill
        return skill

    def get(self, name: str) -> Optional[Skill]:
        return self._skills.get(str(name).lstrip('/').lower())

    def names(self) -> List[str]:
        return list(self._skills)

    def all(self) -> List[Skill]:
        return list(self._skills.values())

    def __bool__(self) -> bool:
        return bool(self._skills)

    def parse(self, text: str) -> Optional[Tuple[str, Optional[Skill], str]]:
        """Read *text* as a skill call: ``(name, skill, arguments)``, the skill
        None when nobody registered that name.  None when *text* is not a call
        at all — an ordinary request — which is every request while no skill
        is registered: with none there is no such syntax."""
        if not self._skills:
            return None
        match = INVOCATION_RE.match(text.strip())
        if match is None:
            return None
        name = match.group(1).lower()
        return name, self._skills.get(name), (match.group(2) or '').strip()

    def unknown(self, name: str) -> str:
        """What the user is told when they call a skill that does not exist."""
        known = ', '.join(f'/{n}' for n in self._skills)
        return f'No skill /{name} — skills: {known}'


# ── The messages of a skill run ───────────────────────────────────────────────

def skill_system_section(skill: Skill, arguments: str) -> str:
    """What is added to the system prompt of the agent that runs *skill*."""
    return (f'## Your job: the /{skill.name} skill\n\n'
            'You were started to carry out one job, described below, and you '
            'start from nothing: you have not seen the conversation the user '
            'was having. What you need to know is in the first message; '
            'anything else you look up with the tools. The rule about how a '
            'turn ends applies to you as it stands.\n\n'
            f'{skill.instructions_for(arguments).strip()}')


def skill_task_message(skill: Skill, arguments: str, briefing: str = '',
                       query: str = '') -> dict:
    """The first — and only — user message the new agent gets."""
    parts = [f'The user ran the skill /{skill.name}.']
    if arguments:
        parts.append(f'What they added to it:\n{arguments}')
    else:
        parts.append('They added nothing to it.')
    if briefing:
        parts.append('Briefing from the conversation they were having — written '
                     'for you by the assistant in it, and all of that '
                     f'conversation you will see:\n{briefing}')
    if query:
        parts.append(f'The query currently in the editor pane:\n```sql\n{query}\n```')
    return {'role': 'user', 'content': '\n\n'.join(parts)}


def briefing_request(skill: Skill, arguments: str) -> dict:
    """What the main agent is asked, when *skill* wants a briefing.

    It is told what the job is, so it can pick what matters for it, and told
    not to do the job itself — a model handed "review" answers with a review."""
    what = (f'It should carry: {skill.briefing.strip()}\n\n'
            if isinstance(skill.briefing, str) and skill.briefing.strip() else '')
    words = f' with: {arguments}' if arguments else ''
    return {
        'role': 'user',
        'content': (
            f'The user ran the skill /{skill.name}{words}. It will be carried '
            'out by a separate agent that starts with an empty context: it '
            'sees none of this conversation, only what you write now.\n\n'
            f'The skill: {skill.description}\n\n'
            'Write the briefing for that agent: the facts from this '
            'conversation it needs for the job and nothing else — what the '
            'user is after, the tables, columns and values that were '
            'established, decisions made, things they said to avoid. Facts, '
            'not a retelling of who said what. Do not include the query in '
            'the editor pane: the agent is given it separately. '
            f'{what}'
            'Do not do the job yourself and do not call any tool: answer '
            'with the briefing as plain text, or with the single word NONE '
            'when nothing in this conversation bears on it.'),
    }


def briefing_text(message: dict) -> str:
    """The briefing out of the main agent's reply; '' for "nothing to pass on"."""
    text = (message.get('content') or '').strip()
    return '' if text.upper().rstrip('.') == 'NONE' else text


def skill_record(skill: Skill, arguments: str, answer: str = '', query: str = '',
                 ran: bool = False) -> List[dict]:
    """What the main conversation keeps of a finished skill run: that the user
    called it, and what came back — so "apply the second point" has something
    to refer to, without the new agent's lookups being replayed into it."""
    words = f' with: {arguments}' if arguments else ''
    parts = []
    if answer:
        parts.append(f'The /{skill.name} agent answered:\n{answer}')
    if query:
        handed = 'handed over this query, which the user had run' if ran \
            else 'handed over this query'
        parts.append(f'The /{skill.name} agent {handed}:\n```sql\n{query}\n```')
    if not parts:
        parts.append(f'The /{skill.name} agent finished without handing anything over.')
    return [
        {'role': 'user',
         'content': f'(The user ran the skill /{skill.name}{words}. A separate '
                    'agent carried it out; it did not see this conversation.)'},
        {'role': 'assistant', 'content': '\n\n'.join(parts)},
    ]
