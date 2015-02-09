


## DSL overview

It's embedded monadic DSL which makes use of cloud haskell

All actions are embedded


## Actor

Main execution unit of a program is a actor. They don't share any data and can
only communicate by sending messages. Message passing is restricted too. Actor
can only receive data from another actor as input parameters or results of child
actors. Sending data is restricted too. Actor can only send input parameters to
child actors or send result of computation to its destination.

Actors have no knowledge how they're connected.

FIXME: describe dataflow net



Scheduling and resource (cluster nodes) allocation works in following way. Each
actor exclusively owns set of nodes which it could use to spawn child actors.
When child finishes execution normally or abnormally its resources are returned
to parent actor's pool of free nodes and could be reused.

FIXME: note resource race


We must account for the fact that every actor could fail either because of
programming error or because of hardware failure. Such failures must be
detected. In general case we cannot do anything sensible and so we have to
simply propagate error to actors which depends on it.

In case of failure all child actors are immediately terminated. This approach is
obviously problematic for achieving fault tolerance since we always have single
point of failure.

Notification is also sent to destination of actor. Since they won't receive data
from failed actor they unable to continue and thus should be terminated.

FIXME: describe failout





## API

All public API is exported from `DNA` module.


### Actor definition

DSL have several types for actors. Data types could be separated into two
groups. One is abstract actors which describes what actor do but doesn't
correspond to running process. They're described below. Other are shell
processes which describe running actors and described in next section

We have several types for actors:

 * `Actor` — This is simplest actor. It receives single value and produces
 single value. Corresponding smart constructor is

```
actor :: (Serializable a, Serializable b)
      => (a -> DNA b)
      -> Actor a b
```

 * `CollectActor` — This one receive group of messages and produces single
   message. It's just a fold.

```
collectActor
    :: (Serializable a, Serializable b, Serializable s)
    => (s -> a -> DNA s)
    -> DNA s
    -> (s -> DNA b)
    -> CollectActor a b

```

 * Mapper FIXME



### Resource acquisition

Following functions could be used for getting resources needed for spawning
actor/group of actors. Basic data type for it is `Resource`. It's opaque token
which represent resources needed for spawning actors.

#### Data types

`Res` data type FIXME

`NNodes` FIXME

`Location`

#### Functions

```
select
    :: Location
    -> Res
    -> DNA Resources
```
It returns resource for single actor. First parameter tells whether actor should
be executed on same node as parent actor. If actor is executed locally
(`Local`) it will execute on same node as parent.


```
selectMany
    :: Res
    -> ResGroup
    -> [GrpFlag]
    -> DNA [Resources]
```

First parameter tells how much nodes do we request. Second is how nodes should
be distributed between child actors. Third is list of flags


### Shell actors

When we spawn actor we get handle to the running actor. It's called `Shell`. It
has two type parameters which describe what kind of data actor receives or
produces. For example:

  `Shell (InputTag a) (OutputTag b)`

It means that shell receives message(s) of type `a` and produce message(s) of type
`b`.

FIXME: tags!


 * `Val`
 * `Grp`
 * `Scatter`
 * `MR`


### Spawning actors and shell processes

We may want to execute actor without creating separate CH process

```
eval :: (Serializable a, Serializable b)
     => Actor a b
     -> a
     -> DNA b

evalClosure :: (Serializable a, Serializable b)
            => Closure (Actor a b)
            -> a
            -> DNA b
```

Eval and evalClosure are simplest form of actor execution. Actor is executed in
the same CH process and no new processes are spawned. Other functions involve
spawning actors on remote nodes.


```
startActor :: (Serializable a, Serializable b)
           => Resources -> Closure (Actor a b) -> DNA (Shell (Val a) (Val b))
```

Starts single actor on remote node and return handle to running actor.


```
startCollector :: (Serializable a, Serializable b)
               => Resources
               -> Closure (CollectActor a b)
               -> DNA (Shell (Grp a) (Val b))
```

Same as `startActor` but starts collector actor


```
startGroup :: (Serializable a, Serializable b)
           => [Resources]
           -> GroupType
           -> Closure (Actor a b)
           -> DNA (Shell (Scatter a) (Grp b))
```

Start group of processes. First is list resources for each actor in
group. Second parameter describes how failures should be treated.
`Normal` means if single actors crashes whole group is terminated.
'Failout` means that if actor crashes group will proceed.

```
startGroupN
    :: (Serializable a, Serializable b)
    => [Resources] -- ^ Resources for actors
    -> GroupType   -- ^ How individual failures should be handled
    -> Int         -- ^ Number of tasks to run
    -> Closure (Actor a b)
    -> DNA (Shell (Val a) (Grp b))
```

Similar to group about but allows to schedule more actors than available
resources. Number of actors is given by third parameter.

```
startCollectorGroup
    :: (Serializable a, Serializable b)
    => [Resources]
    -> GroupType
    -> Closure (CollectActor a b)
    -> DNA (Shell (Grp a) (Grp b))
```

Same as `startGroup` but for collector actors. All actors in group will receive
same input.

```
startCollectorGroupMR
    :: (Serializable a, Serializable b)
    => [Resources]
    -> GroupType
    -> Closure (CollectActor a b)
    -> DNA (Shell (MR a) (Grp b))
```

FIXME:

```
startMappers
    :: (Serializable a, Serializable b)
    => [Resources]
    -> GroupType
    -> Closure (Mapper a b)
    -> DNA (Shell (Scatter a) (MR b))
```

FIXME:




### Connecting acts

Each actor must be connected to exactly one

We have only one function to connecting output of one actor to input of another
one: `connect`

```
connect :: Serializable b => Shell a (tag b) -> Shell (tag b) c -> DNA ()
```

Type signature tells us that we can only connect actors with matching types of
input and output.

```
broadcast :: Shell (Scatter a) b -> Shell (Val a) b
```

```
broadcastParamSlice :: Serializable a
                    => (Int -> [a]) -> Shell (Scatter a) b -> DNA ()
```


FIXME: `Promise` `delay` `await`

FIXME: `Group` `delayGroup` `gather/gatherM`

`broadcast` is used to broadcast value to the all actors in the shell


`Promise` and `delay` `await` are used to obtain results of computation from an actor

`Group` and `gather/gatherM` are used to collect data from group of actors.
Analogous to groups
