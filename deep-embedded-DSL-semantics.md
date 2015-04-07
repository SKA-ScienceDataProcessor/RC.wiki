

# DSL goal #

Goal of DNA DSL as language is to concisely describe data movement in
distributed computation and invocation of computation kernels. It should also
allow describe strategies for recovery from faults. 

As an execution environment it should provide XXX



# DSL description #

Building blocks of DSL are kernels, actors, channels, and values.

  * Computation kernels. All local computations are done by kernels. They're
    either functions which take single parameter and produce single output value
    or some IO action.

  * Actors. In some sense they're similar to kernels in that they accept single
    parameter and produce single result. They're however usually executed on
    remote nodes and could spawn child actors. It's also possible to treat group
    of actor as single logical actor. 

  * Channels. They describe how data should be moved between actors. Channels
    are essential ingredient of DNA but not described here yet.

All values inside DSL are represented by opaque data types which are produced by
actors/kernels and could be passed as parameters to them. It's not possible to
inspect them or do anything but pass to another actor/kernel or use as result of
actor's computation. It should possible to add packing/unpacking values to/from
tuples but it's not covered here.

It's also important to notice that variable doesn't say anything about where
data referred by the variable is located. It could reside on remote node or even
on several nodes in case of value produced by group of actors.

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
  fname <- ann [ioIntensive]
         $ call (static kernMakeTempFile) slice
  -- Now we generate vectors for calculating dot product.
  -- These kernels are executed concurrently
  va <- ann [cpuIntensive]
      $ async (static kernGenerate) slice
  vb <- ann [ioIntensive]
      $ async (static kernReadFile) fname
  -- Now calculate dot product
  call (static kernDotProduct) (va,vb)

-- Full dot product
ddp :: Actor Int Double
ddp = actor $ \size -> do
  partials <- spawnGroup (static ddpWorker) (scatter size)
  res      <- ann [cheap]
            $ spawnCollector (static ddpSummator) (scatter size)
  call print res
```

Syntactically programs looks like an imperative program. Furthermore there's
little distinction between local kernels and remote actors from language point
of view. They both produce take values as parameters and produce new values.

This is intentional. Dataflow graph between actors is defined implicitly and
implementation is free to make semantically preserving changes to it. For
example implementation can merge two actors to avoid transferring data between
them. 

Fact that actors are treated as black boxes which take data as input and produce
some output (very similar to function) have important consequences for dataflow
graph. Since actor don't have access to their grandchildren nor grandchildren
know anything about grandparents they cannot communicate. So data could be only
transferred between sibling actors and between parent and child in both directions.

Another important feature is scheduler hints. We can add annotations to the
kernels which say how much resource does it need. In example above it's
accomplished with `ann` function. Also note that we don't 

It should be also noted that all kernels and actors are used as `Static`
values. It's required to be able to serialize functions and IO action.



## Fault tolerance ##

We must account for the fact that every actor could fail either because of
programming error or because of hardware failure. First of all we must be sure
that neither such failures go undetected nor program will deadlock because of
them. Cloud Haskell allow to monitor for such failures.

Default behavior in case of actor failure is:

  * If actor crashes all child actors terminated immediately. 
  * Actors that depend on output of actor are terminated. It may include parent
    process

Former is needed because children of failed actor cannot communicate with anyone
anymore. Latter is require to avoid deadlock.

In some cases we can recover from errors. For example sometimes we can tolerate
that not all values in group will be delivered. In this case we can drop one
actor from group and continue. This is failout model. 

For some actors it's possible to restart them while leaving children
running. For example we can restart `ddp` in example above if it didn't finish
collection of results if we can lose some of data.



# Cloud haskell implementation #

Description of DSL's semantics above doesn't say anything about
implementation. And this gives us a lot of freedom. Execution of DNA program
could be separated into following stages

1. Separate monadic program into explicit dataflow graph for actors and program
   for local computations and how data is transferred between local actor and
   remote actor. This is done recursively starting from main actor and all
   referenced actors. This is required for next step.

2. Scheduling of DNA program. By this point we know structure of program and
   need allocate resources for execution. This step is quite complicated and a
   lot of algorithmic cleverness is possible.

3. Running scheduled program. Here we need to monitor execution of program and
   recover from faults

It should be also noted that after step 1 or 2 we can get representation of
program which could be serialized and sent to remote for execution. 


XXX How actors are represented and how they are monitored



## Monadic DSL implementation ##

DSL could be implemented as operational monad which allows to observe structure
of program without actually running it. 

## Intermediate representation  ##
