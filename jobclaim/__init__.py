from . import attempt,artifact,commit
MODULES={'attempt':attempt,'artifact':artifact,'commit':commit}

from . import score, segments
MODULES.update(score=score, segments=segments)
