from nanobot.config_base import Base


class SubagentToolConfig(Base):
    """Subagent execution policy."""

    allow_sync: bool = True
