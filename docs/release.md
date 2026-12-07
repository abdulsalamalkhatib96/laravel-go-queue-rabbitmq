# Release policy

v0.9.0 is the first public beta. A successful CI run for the exact release
commit is mandatory, including both test and cluster jobs. The release
workflow creates a new immutable tag, never moves an existing tag, and
marks v0 releases as prereleases. The first beta may be triggered by an
explicit release commit. Later releases require manual review.

Before v1.0.0: real deployments and feedback, API stability review,
independent security review, representative performance/load results,
tested compatibility scope and documented failure recovery. Do not certify
arbitrary network partitions or majority-loss recovery. A passed CI does
not make the driver production-certified.
