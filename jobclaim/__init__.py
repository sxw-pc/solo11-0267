from . import attempt,artifact,commit
MODULES={'attempt':attempt,'artifact':artifact,'commit':commit}

from . import launch, mount
MODULES.update(mount=mount, launch=launch)

from . import bundle
MODULES.update(bundle=bundle)
