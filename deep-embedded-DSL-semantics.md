

# DSL goal #

Goal of DNA DSL as language is to concisely describe data movement in distributed computation
and invocation of kernels. It should also allow describe strategies for recovery from faults.

As an execution environment it should provide XXX



# DSL description #

Building blocks of DSL are kernels, actors and channels.

  * Computation kernels. All local computations are done by kernels. They're
    either functions which take single parameter and produce single output value
    or some IO action.

  * Actors. In some sense they're similar to kernels in that they accept single
    parameter and produce single result. They're however usually executed on
    remote nodes and could spawn child actors. It's also possible to treat group
    of actor as single logical actor. 

  * Channels. They describe how data should be moved between actors. Channels
    are essential ingredient of DNA but not described here yet.

  * Values. They refer to values produced by either kernels or actors. They're
    not tied to the actor. For example value produced by group of actor is
    scattered 

Here is example of distributed dot product:

```.haskell
kernReadFile :: FilePath → IO (Vector Double)
kernReadFile fname = ...

kernGenerate :: (Int,Int) → IO (Vector Double)
kernGenerate (off,n) = ...

kernMakeTempFile :: (Int,Int) -> IO FilePath
kernMakeTempFile = ...

-- Calculates dot product of slice of a vector
ddpWorker :: Actor (Int,Int) Double
ddpWorker = actor $ \slice -> do
  -- Generate temporary file (we skip cleanup here)
  -- This function executed synchronously. 
  fname <- call (static kernMakeTempFile) slice
  -- Now we generate vectors for calculating dot product.
  -- These kernels are executed concurrently
  va <- async (static kernGenerate) slice
  vb <- async (static kernReadFile) fname
  -- Now calculate dot product
  call (static kernDotProduct) (va,vb)

-- Full dot product
ddp :: Actor Int Double
ddp = actor $ \size -> do
  partials <- spawnGroup (static ddpWorker) (scatter size)
  res      <- spawnCollector (static ddpSummator) (scatter size)
  call print res
```

Syntactically programs looks like an imperative program. Furthermore there's
little distinction between local kernels and remote actors from language point
of view.

This is intentional. Dataflow graph between actors is defined implicitly and
implementation is free to make semantically preserving changes to it. For
example implementation can merge two actors to avoid transferring data between
them. 

Since actors have no access to inner structure of its children they're black box
and neither we can reach grandchildren actors nor they can reach back. So data
could be transferred either between sibling actors or between parent and child.

For needs of scheduling we need to add annotation to kernels which will tell how
much resources this kernel need. There's no need to add such annotations for
actor since they could be inferred from actor.



## Fault tolerance ##

By default actor failures are handled in following way

  * If actor crashes all child actors terminated immediately. 
  * Actors that depend on output of actor are terminated. It may include parent
    process

This is only thing we can do in general case since crashed actor will not
produce data which is needed for other actor to make progress. They're stuck
forever and we have to terminate them.

In some cases we can recover from errors. For example sometimes we cat tolerate
that not all values in group will be delivered 

For some actors it's possible to restart them while leaving children
running. For example we can restart `ddp` in example above.




# Cloud haskell implementation #

Execution of program could be separated into following stages

1. Separate monadic program into explicit dataflow graph for actors and program
   for local computations. 

2. Scheduling of DNA program. We need to allocate nodes for actors to run. Note
   that it's possible to have serializable DNA program after step 1 or 2. So we
   can send such program to remote node.

3. Running scheduled program.



# DSL implementation #

DSL could be implemented as operational monad which allows to observe structure
of program without actually running it. 
