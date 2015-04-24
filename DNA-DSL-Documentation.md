
## Summary

DNA is a data flow DSL aimed at expressing data movement and initiation of
computational kernels for numerical calculations. We use the "actor/channel"
paradigm, which allows for a descriptive approach that separates definition
from execution strategy. Our target is data intensive high performance computing
applications that employ hierarchical cluster scheduling techniques. Furthermore,
we provide infrastructure for detailed profiling and high availability, allowing
recovery for certain types of failures.

DNA is presently implemented as an embedded monadic DSL on top of the 
well-established distributed programming framework "Cloud Haskell".
This document describes the structure of the language at a high level,
followed by detailed specifications and use cases for the introduced
primitives. We will give examples at several points.

## DNA - high level structure

### Definition of abstract data flow graphs in DNA

DNA programs are composed of actors and channels. DNA provides means for
defining an abstract data flow graph using programming language primitives.

Actors are executed concurrently, don't share state and can only communicate
using a restricted message passing scheme.

Every actor can receive either one or many inputs of the same type and produce
either one or multiple outputs. This depends on the type of the actor: For example,
a single `Actor` will only ever accept one input parameter and produce one
result. On the other hand, a group of `Actor`s will produce an unordered set of
values of same type. Finally, a `CollectActor` receives a group of values 
while producing a single result. In general, actors have no knowledge where 
their input parameters come from or where result will be sent, these connections
will be made from the outside.

Actors are spawned hierarchically, so every actor but the first will be created
by a parent actor. Communication is forced to flow along these hierarchies:
Both inputs and results can only be sent to and received from either the parent
actor or sibling actors on the same level.

Furthermore, DNA offers the possibility to spawn 'groups' of actors. Every actor
in a group will run the same code, but using different input parameters. To
distinguish actors in a group, they get assigned ranks from  0 to `N-1`.
Conceptually,  a group of actors is treated as single actor which runs on
several execution elements simultaneously.

To illustrate this, here is example of distributed dot product. We assume that
`ddpComputeVector`, `ddpReadVector` and `splitSlice` are already defined:

```.haskell
-- Calculate dot product of slice of full vector
ddpProductSlice :: Actor Slice Double
ddpProductSlice = actor $ \(fullSlice) -> duration "vector slice" $ do
    -- Calculate slice of full vector
    nProc <- groupSize -- Size of group of actors
    rnk   <- rank      -- Rank of this actor in group
    let slice = splitSlice fullSlice nProc rnk
    -- Start local processes
    resVA   <- select Local (N 0)
    resVB   <- select Local (N 0)
    shellVA <- startActor resVA $(mkStaticClosure 'ddpComputeVector)
    shellVB <- startActor resVB $(mkStaticClosure 'ddpReadVector   )
    -- Connect actors
    sendParam slice              shellVA
    sendParam (fname, Slice 0 n) shellVB
    futVA <- delay Local shellVA
    futVB <- delay Local shellVB
    -- Obtain results from child actors
    va <- duration "receive compute" $ await futVA
    vb <- duration "receive read"    $ await futVB
    return $ (S.sum $ S.zipWith (*) va vb :: Double)

-- Calculate dot product of full vector
ddpDotProduct :: Actor Int64 Double
ddpDotProduct = actor $ \size -> do
    -- Chunk & send out
    res   <- selectMany (Frac 1) (NNodes 1) [UseLocal]
    shell <- startGroup res Normal $(mkStaticClosure 'ddpProductSlice)
    sendParam (Slice 0 size) (broadcast shell)
    -- Collect results
    partials <- delayGroup shell
    x <- gather partials (+) 0
    return x

main :: IO ()
main = dnaRun rtable $ do
    b <- eval ddpDotProduct (400*1000*1000)
    liftIO $ print b
  where
    rtable = ...
```

This generates an actor tree of the following shape:

```
         ddpDotProduct
               | 
        ddpProductSlice
        /             \
ddpComputeVector  ddpReadVector
```

Here `ddpDotProduct` is a single actor, which takes exactly one parameter
`size` and produces exactly the sum as its output. On the other hand,
`ddpProductSlice` is an actor group, which sums up a portion of the full
dot-product. Finally, `ddpComputeVector` and `ddpReadVector` are two
child actor groups (TODO: correct?), which for our example are supposed
to generate or read the requested vector slice from the hard desk,
respectively.

### Scheduling data flow programs for execution.

Scheduling, spawning and generation of the runtime data flow graph are handled
separately. The starting point for scheduling is the cluster architecture
descriptor, which describes the resources available to the program.

For DNA, we are using the following simple algorithm: First a control actor
starts the program.  This actor will be assigned exclusively all resources
available to the program, which it can then in turn allocate to it spawn child
actors. When a child actor finishes execution (either normally or abnormally),
its resources are returned to parent actor's resource pool and can be reused.

### High Availability

We must account for the fact that every actor could fail at any point. This could
not only happen because of hardware failures, but also due to programming errors.
In order to maintain the liveness of the data flow network, we must detect such
failures, no matter the concrete reason. In the worst case, our only choice is to
simply terminate all child processes and propagate the error to actors which depend
on the failed actor. This approach is obviously problematic for achieving
fault tolerance since we always have a single point of failure.

To improve stability, we need to make use of special cases. For example, let us
assume that a single actor instance in large group fails. Then in some case it
makes sense to simply ignore the failure and discard the partial result. This
is the "failout" model. To use these semantics in the DNA program, all we
need to do is to change the parameter to `startGroup` from `Normal` to `Failout`.

Another important recovery technique is restarting failed processes. This
obviously loses the current state of the restarted process, so any accumulated
data is lost. In the current design, we only support this approach
for `CollectActor`s.

XXX Example - re-discovery of intermediate collector


### Profiling

For maintaing a robust system performance, we track
the performance of all actors and channels. This should allow us
to assess exactly how performance is shaped by not only scheduling
and resource allocation, but also performance of individual software
and hardware components. For example, we might decide
to change the scheduling with the goal of eliminating idle times,
optimise kernels better or decide to run a kernel on more suitable
computation hardware were available.

However, in order to facilitate making informed decisions about such changes,
it is not only important to collect raw performance numbers such as
time spent or memory consumed. For understanding the performance of
the whole system we need to put our measurements into context. This
means that we should associate them from the ground up with the
data flow structure of the program.

Our approach is therefore to implement profiling as an integral
service of the DNA runtime. The generated profile will automatically
track the overall performance of the system, capturing timings of all
involved actors and channels. Furthermore, wherever possible the data
flow program should contribute extra information about its activity,
such as number of floating point operations expected or
amount of raw data transferred. In the end, we will use the key
performance metrics derived from these values in order to visualise the
whole system performance in a way that will hopefully allow for
painless optimisation of the whole system.

-------------------------------------------------------------------------------

## Specification

All public API is exported from `DNA` module.


### Actor definition

Data types which describe actors could be divided in two groups. First is data
types which describe what actor do and another one is handle for running
actor. Latter is described in another section.

We have following data types for actors with different behavior. All have two
type parameters. First is type of input messages and second is type of output
message. Every actor have corresponding smart constructor which is only way to
create instance of data type.

All data types and smart constructors for actors are listed below:

 * `Actor` — This is simplest actor. It receives single value and produces
 single value. Corresponding smart constructor is

```.haskell
actor :: (Serializable a, Serializable b)
      ⇒ (a → DNA b)
      → Actor a b
```

As it could be seen from type signature of `actor` it's just an effectful
function which receives parameter and computes another value possibly doing
something else in process.


 * `CollectActor` — This one receive group of messages and produces single
   message. It's just a fold which allows to produce aggregate value from
   unordered set of messages.

```.haskell
collectActor
    :: (Serializable a, Serializable b, Serializable s)
    ⇒ (s → a → IO s)
    → IO s
    → (s → IO b)
    → CollectActor a b

```

This is more complicated function. It takes three parameters. First is step
function. It takes current state, incoming message and produces new actor's
state. It's invoked when next message arrives. Second parameter allows to obtain
initial actor's state. It's invoked once at actor's start. Last parameter is
function which obtains actor's result from it state.

 * `Mapper` - this actor receives single input messages and generates set of
   output messages.

```.haskell
mapper :: (Serializable a, Serializable b, Serializable s)
       ⇒ (a → IO s)
       → (s → IO (Maybe (s, b)))
       → (Int → b → Int)
       → Mapper a b
mapper = Mapper
```

First parameter converts input value to the internal state. Second one produces
output value and new state given old one. Last one select where to send result
value. It's function which takes total number of possible destinations, output
value and produces index of destination to which result will be sent.



#### DNA functions

Following functions do not fit into categories below and thus are listed here:

```.haskell
rank :: DNA Int
```

Obtain rank of process in group. Every process in group of size `N` assigned
rank from `0` to `N-1`. Single processes have rank `0`.

```.haskell
groupSize :: DNA Int
```

Obtain size of group of processes. For single processes it's `1`.




-------------------------------------------------------------------------------

### Resource acquisition

To actually spawn actor/group of actors we need to allocate resources (cluster
nodes) first. Functions and data types for doing that are described in this
section.

Following functions could be used for getting resources needed for spawning
actor/group of actors. Basic data type for it is `Resource`. It's opaque token
which represent resources needed for spawning actors.

#### Data types

* `Resource` is opaque handle to resources for single actor. This data type
  could only be obtained by calling `select`/`selectMany` functions. Also
  resource should be used exactly once. Any attempt to use it twice will result
  in error. Sadly there's no way disallow such situations statically.

* `Res` describes how many nodes we want to allocate either to single actor
  process or to the group of processes as whole.

```.haskell
data Res
    = N    Int
    | Frac Double
```
Constructor `N` means that we request exactly `n` nodes and `Frac` means that we
request fraction of total pool of free nodes and should lie in (0,1] range.

* `ResGroup` describes how to divide allocated nodes between worker processes.

```.haskell
data ResGroup
    = NWorkers Int
    | NNodes   Int
```

`NWorkers` means that we want to divide nodes evenly between `n` actors.
`NNodes` means that we want allocate no less that `n` nodes for each actors. In
latter case DSL will allocate resources for as many actors as possible given constraints.

* `Location` describes where actor should be spawned. On `Local` means that
  actor will be spawned on same node. `Remote` means that actor will spawned on
  some other node

```.haskell
data Location = Remote
              | Local
```

* `GroupType` describes how failures in group of processes are treated.
  `Normal` means that if single process in group fails it treated as if whole
  group failed. And `Failout` means that result of failed process will be
  silently discarded.

```.haskell
data GroupType
    = Normal
    | Failout
```

* `GrpFlags` is data type for passing additional flags to
  `selectMany`. Currently only supported flag is `UseLocal` which means that we
  want to include local node into list of allocated nodes.

```.haskell
data GrpFlag
    = UseLocal
```


#### Functions

These functions are only means of getting `Resource` which is required for
spawning actors. If it's not possible to allocate requested resources fatal
error will be raised and actor will be terminated. Meaning of parameters is
explained in section above.


```.haskell
select
    :: Location
    → Res
    → DNA Resources
```
It requests resource for single actor.

```.haskell
selectMany
    :: Res
    → ResGroup
    → [GrpFlag]
    → DNA [Resources]
```

And this one requests resources for group of actors. Also if you need to
allocate resources for group of actors you should use `selectMany`.


-------------------------------------------------------------------------------
## Implementation

### Shell actors

When we spawn actor or group of actors we get handle to the running actor. It's
called `Shell`. Note that we treat actors and groups of actors uniformly here.
`Shell` data type has two type parameters which describe what kind of data actor
receives or produces. For example:

  `Shell (InputTag a) (OutputTag b)`

Also both input and output types have tags which describe how many messages data
type produces and how this actor could be connected with others.  It means that
shell receives message(s) of type `a` and produce message(s) of type
`b`. Following tags are supported:

* `Val` means that actor receives/produces single value.

* `Grp` means that actor receives/produces unordered group of values.

* `Scatter` only appears as input tag. It means that we may want to scatter
  value to set of running actors

* `MR` - is another communication protocol for producing set of values which is
  used for map-reduce hence the name.



### Spawning actors

We may want to execute actor without creating separate CH process:

```.haskell
eval :: (Serializable a, Serializable b)
     ⇒ Actor a b
     → a
     → DNA b

evalClosure :: (Serializable a, Serializable b)
            ⇒ Closure (Actor a b)
            → a
            → DNA b
```

Eval and evalClosure are simplest form of actor execution. Actor is executed in
the same CH process and no new processes are spawned. Other functions involve
spawning actors on remote nodes.


```.haskell
startActor :: (Serializable a, Serializable b)
           ⇒ Resources
           → Closure (Actor a b)
		   → DNA (Shell (Val a) (Val b))
```
Starts single actor on remote node and return handle to running actor.


```.haskell
startCollector :: (Serializable a, Serializable b)
               ⇒ Resources
               → Closure (CollectActor a b)
               → DNA (Shell (Grp a) (Val b))
```
Same as `startActor` but starts collector actor


```.haskell
startGroup :: (Serializable a, Serializable b)
           ⇒ [Resources]
           → GroupType
           → Closure (Actor a b)
           → DNA (Shell (Scatter a) (Grp b))
```
Start group of processes. First is list resources for each actor in
group. `GroupType` parameter describes how failures should be treated.


```.haskell
startGroupN
    :: (Serializable a, Serializable b)
    ⇒ [Resources]
    → GroupType
    → Int
    → Closure (Actor a b)
    → DNA (Shell (Val a) (Grp b))
```

Similar to group about but allows to schedule more actors than available
resources. Number of actors is given by third parameter. Note that same input
will be send to all actors in group as evidenced by input tag of `Shell`.

```.haskell
startCollectorGroup
    :: (Serializable a, Serializable b)
    ⇒ [Resources]
    → GroupType
    → Closure (CollectActor a b)
    → DNA (Shell (Grp a) (Grp b))
```
Same as `startGroup` but for collector actors. All actors in group will receive
same set of messages.

```.haskell
startMappers
    :: (Serializable a, Serializable b)
    ⇒ [Resources]
    → GroupType
    → Closure (Mapper a b)
    → DNA (Shell (Scatter a) (MR b))
```

Start mappers for the map-reduce. Parameters have usual meaning.

```.haskell
startCollectorGroupMR
    :: (Serializable a, Serializable b)
    ⇒ [Resources]
    → GroupType
    → Closure (CollectActor a b)
    → DNA (Shell (MR a) (Grp b))
```

Start collector processes as reducers. Parameters have usual meaning.



-------------------------------------------------------------------------------

### Connecting actors

Each actor must be connected to exactly one destination and consequently could
only receive input from singe source. connection actor twice will result in
runtime error.


```.haskell
connect :: Serializable b ⇒ Shell a (tag b) → Shell (tag b) c → DNA ()
```

Only function for connecting output of one actor to input of another one. Type
signature tells us that we can only connect actors with matching types of input
and output.


```.haskell
broadcast :: Shell (Scatter a) b → Shell (Val a) b
```
Convert shell which receives set of value to shell which receives single
value. Same value will be broadcasted to all actors in group.


```.haskell
broadcastParamSlice
    :: Serializable a
    ⇒ (Int → [a])
	→ Shell (Scatter a) b
	→ DNA ()
```
Send parameters to group of actors. First parameter is function which produces
list of requested length. Items from this list are sent to actors in group.


#### Promises

Data type `Promise` describe result of actor's computation which is not yet
received.

```.haskell
await :: Serializable a ⇒ Promise a → DNA a
```

`await` could be used to obtain result from promise. If actor didn't sent result
yet it will bloc until result arrives.

```.haskell
delay :: Serializable b ⇒ Location → Shell a (Val b) → DNA (Promise b)
```

`delay` allows to obtain promise from shell. This amounts to connecting actor.


#### Promises for groups

Similar data type and functions exist for groups of actors. `Group` corresponds
to `Promise`


```.haskell
gather  :: Serializable a ⇒ Group a → (b → a → b) → b → IO b
gatherM :: Serializable a ⇒ Group a → (b → a → IO b) → b → IO b
```

Obtains results from group of actors by folding results



```.haskell
delayGroup :: Serializable b ⇒ Shell a (Grp b) → DNA (Group b)
```
Similar to `delay` but for group of actors.


----------------------------------------------------------------

### Profiling

To request profiling of a DNA program component, it simply has to be wrapped
into a `profile` bracketing function:

```.haskell
  profile :: String
          → [ProfileHint]
          → DNA a
          → DNA a
```

. For example, it is useful (TODO: to the
point that it should *really* be automatic) to wrap actors in such a bracket
function by default:

```.haskell
  ddpReadVector = actor $ \(fname, Slice off n) ->
    profile "read vector" [] $ do
      liftIO $ readData n off fname
```

The first argument to `profile` is a name, which will be used in profile analysis
to refer to profiling data collected about the contained code. In the above
example, this means that DNA would track the times at which the `read vector`
actor was running, from which we could already derive basic statistics such
as instance count and total time spent.

The second parameter to `profile` allows us to customise this behaviour. The
idea is that we provide "hints" to the DNA framework about what kind of work
the contained code is doing. This will prompt the framework to track more
specialised performance metrics, which will allow us to say a lot more about
why the actor performance turned out as it was.

This is especially useful if we can quantify our performance hints. In the 
above example, we could add an I/O profiling hint:

```.haskell
    profile "read vector" [ iOHint{hintReadBytes = fromIntegral (n * 8)} ] $ do
      liftIO $ readData n off fname
```

Which would tell the profiling subsystem that we expect to read `n*8`
bytes from a file system in this actor. The effect of this will be
that we will look at file system I/O of the code so we can compare
it with the provided reference point. Furthermore, together with
actor run time this allows us to easily derive performance metrics
such as data trasfer rates.

Perhaps more interestingly, we can also annotate actors with actual work loads:

```.haskell
    profile "compute sum" [ floatHint{hintDoubleOps = fromIntegral (2*n)} ] $
      return $ (S.sum $ S.zipWith (*) va vb :: Double)
```

This documents `n*2` double floating point operations. Profiling will use
hardware performance counters to check for how many floating point operations
have actually been executed. In the end, this will allow the profiling tool
to estimate how many floating point operations the program could execute
per second (FLOP/s).
