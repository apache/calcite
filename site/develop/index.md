---
layout: page
title: Developing Calcite
---
<!--
{% comment %}
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements.  See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to you under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License.  You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
{% endcomment %}
-->

Want to help add a feature or fix a bug?

* TOC
{:toc}

## Source code

You can get the source code by
[downloading a release]({{ site.baseurl }}/downloads)
or from source control.

Calcite uses git for version control.  The canonical source is in
[Apache](https://gitbox.apache.org/repos/asf/calcite.git),
but most people find the
[Github mirror](https://github.com/apache/calcite) more
user-friendly.

## Download source, build, and run tests

Prerequisites are Git,
and Java (JDK 8, 11, 17, 21 or 24) on your path.
The build compiles the code with JDK 25; see
[the JDK that compiles Calcite]({{ site.baseurl }}/docs/howto.html#the-jdk-that-compiles-calcite).

Create a local copy of the Git repository, `cd` to its root directory,
then build using Gradle:

{% highlight bash %}
$ git clone https://github.com/apache/calcite.git
$ cd calcite
$ ./gradlew build
{% endhighlight %}

The HOWTO describes how to
[build from a source distribution]({{ site.baseurl }}/docs/howto.html#building-from-a-source-distribution),
[set up an IDE for contributing]({{ site.baseurl }}/docs/howto.html#setting-up-an-ide-for-contributing),
[run more or fewer tests]({{ site.baseurl }}/docs/howto.html#running-tests) and
[run integration tests]({{ site.baseurl }}/docs/howto.html#running-integration-tests).

## JIRA accounts
Calcite uses [JIRA](https://issues.apache.org/jira/browse/CALCITE) for issues/case management.
You must have a JIRA account in order to log cases and issues.

### I already have an ASF JIRA account and want to be added as a contributor
If you already have an ASF JIRA account, you do not need to sign up for a
new account. Please email [jira-requests@calcite.apache.org](mailto:jira-requests@calcite.apache.org)
using the following template, so that we can add your account to the
contributors list in JIRA:

[**[Open the template in your email client]**](mailto:jira-requests@calcite.apache.org?subject=Add%20me%20as%20a%20contributor%20to%20JIRA&body=Hello,%0A%0APlease%20add%20me%20as%20a%20contributor%20to%20JIRA.%0AMy%20JIRA%20username%20is:%20[INSERT%20YOUR%20JIRA%20USERNAME%20HERE]%0A%0AThanks,%0A[INSERT%20YOUR%20NAME%20HERE])
{% highlight text %}
Subject: Add me as a contributor to JIRA

Hello,

Please add me as a contributor to JIRA.
My JIRA username is: [INSERT YOUR JIRA USERNAME HERE]

Thanks,
[INSERT YOUR NAME HERE]
{% endhighlight %}


### I do not have an ASF JIRA account, want to request an account and be added as a contributor
Please request an account using the [ASF's self-serve facility](https://selfserve.apache.org/jira-account.html).

## Contributing

We welcome contributions.

If you are planning to make a large contribution, talk to us first! It
helps to agree on the general approach. Log a
[JIRA case](https://issues.apache.org/jira/browse/CALCITE) for your
proposed feature or start a discussion on the dev list.

Before opening up a new JIRA case, have a look in the existing issues.
The feature or bug that you plan to work on may already be there.

If a new issue needs to be created, it is important to provide a
concise and meaningful summary line. It should imply what the end user
was trying to do, in which component, and what symptoms were seen.
If it's not clear what the desired behavior is, rephrase: e.g.,
"Validator closes model file" to "Validator should not close model file".

Contributors to the case should feel free to rephrase and clarify the
summary line. If you remove information while clarifying, put it in
the description of the case.

Design discussions may happen in various places (email threads,
Github reviews) but the JIRA case is the canonical place for those
discussions. Link to them or summarize them in the case.

When implementing a case, especially a new feature, make sure
the case includes a functional specification of the change. For instance,
"Add a IF NOT EXISTS clause to the CREATE TABLE command; the command is
a no-op if the table already exists." Update the description if
the specification changes during design discussions or implementation.

When implementing a feature or fixing a bug, endeavor to create
the jira case before you start work on the code. This gives others
the opportunity to shape the feature before you have gone too far down
(what the reviewer considers to be) the wrong path.

The best place to ask for feedback related to an issue is the developers list.
Please avoid tagging specific people in the JIRA case asking for feedback.
This discourages other contributors to participate in the discussion and
provide valuable feedback.

If there is a regression that seems to be related with a particular commit,
feel free to tag the respective contributor(s) in the discussion.

If you are going to take on the issue right away assign it to yourself.
To assign issues to yourself you have to be registered in JIRA as a contributor.
In order to do that, please follow the instructions outlined in the
[JIRA Accounts](#jira-accounts) section.

If you are committed to fixing the issue before the upcoming release set
the fix version accordingly (e.g., 1.20.0), otherwise leave it as blank.

If you pick up an existing issue, mark it 'in progress', and when it's
finished flag it with 'pull-request-available'.

If for any reason you decide that an issue cannot go into the ongoing
release, reset the fix version to blank.

During a release, the release manager will update the issues that were
not completed for the current release to the next release.

There are cases where the JIRA issue may be solved in the discussion
(or some other reason) without necessitating a change. In such cases,
the contributor(s) involved in the discussion should:
 * resolve the issue (do not close it);
 * select the appropriate resolution cause ("Duplicate", "Invalid", "Won't fix", etc.);
 * add a comment with the reasoning if that's not obvious.

Fork the GitHub repository, and create a branch for your feature.

Develop your feature and test cases, and make sure that
`./gradlew build` succeeds. (Run extra tests if your change warrants it.)

Commit your change to your branch, and use a comment that starts with
the JIRA case number, like this:

{% highlight text %}
[CALCITE-345] AssertionError in RexToLixTranslator comparing to date literal
{% endhighlight %}

If your change had multiple commits, use `git rebase -i main` to
squash them into a single commit, and to bring your code up to date
with the latest on the main line.

In order to keep the commit history clean and uniform, you should
respect the following guidelines.
 * Read the messages of previous commits, and follow their style.
 * The first line of the commit message must be a concise and useful
description of the change.
 * The message is often, but not always, the same as the JIRA subject.
If the JIRA subject is not clear, change it (perhaps move the original
subject to the description of the JIRA case, if it clarifies).
 * Leave a single space character after the JIRA id.
 * Start with a capital letter.
 * Do not finish with a period.
 * Use imperative mood ("Add a handler ...") rather than past tense
("Added a handler ...") or present tense ("Adds a handler ...").
 * If possible, describe the user-visible behavior that you changed
("FooCommand now creates directory if it does not exist"), rather than
the implementation ("Add handler for FileNotFound").
 * If you are fixing a bug, it is sufficient to describe the bug
 ("NullPointerException if user is unknown") and people will correctly
 surmise that the purpose of your change is to fix the bug.
* If your Jira title refers to terminology, please capitalize the first
  letter ("arrow -> Arrow") and properly format the names of software and
  technologies (e.g., "Mysql -> MySQL").

Then push your commit(s) to GitHub, and create a pull request from
your branch to the calcite main branch. Update the JIRA case
to reference your pull request, and a committer will review your
changes.

The pull request may need to be updated (after its submission) for three main
reasons:
1. you identified a problem after the submission of the pull request;
2. the reviewer requested further changes;
3. the CI build failed, and the failure is not caused by your changes.

In order to update the pull request, you need to commit the changes in your
branch and then push the commit(s) to GitHub. You are encouraged to use regular
 (non-rebased) commits on top of previously existing ones.

When pushing the changes to GitHub, you should refrain from using the `--force`
parameter and its alternatives. You may choose to force push your changes under
 certain conditions:
 * the pull request has been submitted less than 10 minutes ago and there is no
 pending discussion (in the PR and/or in JIRA) concerning it;
 * a reviewer has explicitly asked you to perform some modifications that
 require the use of the `--force` option.

In the special case, that the CI build failed, and the failure is not
caused by your changes create an empty commit (`git commit --allow-empty`) and
push it.

## Null safety

Apache Calcite annotates its code with [JSpecify](https://jspecify.dev/) and verifies it with
[NullAway](https://github.com/uber/NullAway) to avoid unexpected `NullPointerExceptions`.

NullAway verifies the `main` and `jmh` source sets of every module; `:ubenchmark` keeps its code
in `jmh`. Test code is not verified.

Every package in those source sets declares `@NullMarked` from `org.jspecify.annotations` in its
`package-info.java`, which makes types non-nullable unless they are annotated `@Nullable`.
A package annotation does not apply to subpackages, so a new package needs a `package-info.java`
of its own:

    @NullMarked
    package org.apache.calcite.adapter.example;

    import org.jspecify.annotations.NullMarked;

NullAway analyzes only `@NullMarked` code (`NullAway:OnlyNullMarked`). So that a forgotten
`package-info.java` cannot leave a package unverified, the `RequireExplicitNullMarking` check fails
the build when a class in a verified module is neither `@NullMarked` nor `@NullUnmarked`.

A new module needs no build change to be verified, but `RequireExplicitNullMarking` fails its build
until each of its packages declares `@NullMarked`.

NullAway runs whenever Gradle compiles main sources with `jdkBuildVersion` 21 or later, which
includes the default build. To check only the main and `jmh` sources, run the same command as CI:

    ./gradlew classes jmhClasses

Here's a small introduction to null-safe programming:

* By default, parameters, return values and fields are non-nullable, so refrain from using `@NonNull`
* Local variables infer nullness from the expression, so you can write `Object v = ...` instead of `@Nullable Object v = ...`
* Avoid the use of `javax.annotation.*` annotations. The annotations from `jsr305` do not support cases like `List<@Nullable String>`
so it is better to stick with `org.jspecify.annotations.Nullable`.
  You might want to configure your IDE to exclude `javax.annotation.*` annotations from code completion.

* An unannotated type variable such as `<T>` accepts only non-null type arguments. Declare
  `<T extends @Nullable Object>` for a type variable whose type argument may be nullable, as `Linq4j` does:

        // Enumerable<@Nullable String> is rejected
        public static <T> Enumerable<T> singletonEnumerable(final T element)
        // Enumerable<@Nullable String> is accepted
        public static <T extends @Nullable Object> Enumerable<T> asEnumerable(final List<T> list)

* `@Contract` from `org.apache.calcite.annotations` states how the nullness of a method's result
  follows from its arguments. A clause lists one constraint per parameter, then `->` and the result;
  `_` places no constraint on its argument. Calcite uses two forms:
  * `@Contract("!null, _ -> !null")`, and likewise `"!null -> !null"` or `"!null, !null -> !null"`:
    when every argument marked `!null` is non-null, the result is non-null. The clause says nothing
    about the result for a null argument.
  * `@Contract("null -> false")`: the method returns `false` for a null argument, so NullAway treats
    the argument as non-null where the method returned `true`.

  NullAway checks the clauses that end in `-> !null` against the method body
  (`NullAway:CheckContracts`) and trusts the others, such as `null -> false`.
  `@Contract` cannot describe a receiver parameter, a varargs method, or a type argument such as
  `Enumerable<@Nullable T>`.

* NullAway verifies code method by method. That means, it can't account for method execution order.
  That is why `@Nullable` fields should be verified in each method where they are used.
  If you split logic into multiple methods, you might want verify null once, then pass it via non-nullable parameters.
  For fields that start as null and become non-null later, use `org.apache.calcite.annotations.MonotonicNonNull`.
  For fields that have already been checked against null, use `org.apache.calcite.annotations.RequiresNonNull`.
  Those annotations come from the `calcite-annotations` artifact, which `calcite-linq4j` and `calcite-core` depend on,
  and they are not retained at run time.

* If you are absolutely sure the value is non-null, you might use `org.apache.calcite.linq4j.Nullness.castNonNull(T)`.
  The intention behind `castNonNull` is like `trustMeThisIsNeverNullHoweverTheVerifierCantTellYet(...)`

* If the expression is nullable, however, you need to pass it to a non-null method, use `Objects.requireNonNull`.
  It allows to have a better error message that includes context information.

* NullAway ships nullness models for the JDK and for popular libraries, so Calcite needs no stub
  files of its own. When a third-party signature is modelled wrongly, add a
  [library model](https://github.com/uber/NullAway/wiki/Library-Models) rather than a suppression.

* In array types, a type annotation appears immediately before the type component (either the array or the array component) it refers to.
  This is explained in the [Java Language Specification](https://docs.oracle.com/javase/specs/jls/se8/html/jls-9.html#jls-9.7.4).

        String nonNullable;
        @Nullable String nullable;

        java.lang.@Nullable String fullyQualifiedNullable;

        // array and elements: non-nullable
        String[] x;

        // array: nullable, elements: non-nullable
        String @Nullable [] x;

        // array: non-nullable, elements: nullable
        @Nullable String[] x;

        // array: nullable, elements: nullable
        @Nullable String @Nullable [] x;

        // arrays: nullable, elements: nullable
        // x: non-nullable
        // x[0]: non-nullable
        // x[0][0]: nullable
        @Nullable String[][] x;

        // x: nullable
        // x[0]: non-nullable
        // x[0][0]: non-nullable
        String @Nullable [][] x;

        // x: non-nullable
        // x[0]: nullable
        // x[0][0]: non-nullable
        String[] @Nullable [] x;

* By default, generic parameters can be both nullable and non-nullable:

        class Holder<T> { // can be both nullable
            final T value;
            T get() {
                return value; // works
            }
            int hashCode() {
                return value.hashCode(); // error here since T can be nullable
            }

* However, default bounds are non-nullable, so if you write `<T extends Number>`,
  then it is the same as `<T extends @NonNull Number>`.

        class Holder<T extends Number> { // note how this T never permits nulls
            final T value;
            Holder(T value) {
                this.value = value;
            }
            static <T> Holder<T> empty() {
                return new Holder<>(null); // fails since T must be non-nullable
            }

* If you need "either nullable or non-nullable `Number`", then use `<T extends @Nullable Number>`,

* If you need to ensure the type is **always** nullable, then use `<@Nullable T>` as follows:

        class Holder<@Nullable T> { // note how this requires T to always be nullable
            protected T get() { // Default implementation.
                // Default implementation returns null, so it requires that T must always be nullable
                return null;
            }
            static void useHolder() {
                // T is declared as <@Nullable T>, so Holder<String> would not compile
                Holder<@Nullable String> holder = ...;
                String value = holder.get();
            }

## Continuous integration testing

Calcite exploits [GitHub actions](https://github.com/apache/calcite/actions?query=branch%3Amain) for continuous
integration testing.

## Getting started

Calcite is a community, so the first step to joining the project is to introduce yourself.
Join the [developers list](https://mail-archives.apache.org/mod_mbox/calcite-dev/)
and send an email.

If you have the chance to attend a [meetup](https://www.meetup.com/Apache-Calcite/),
or meet [members of the community](https://calcite.apache.org/develop/#project-members)
at a conference, that's also great.

Choose an initial task to work on. It should be something really simple,
such as a bug fix or a [Jira task that we have labeled
"newbie"](https://issues.apache.org/jira/issues/?jql=labels%20%3D%20newbie%20%26%20project%20%3D%20Calcite%20%26%20status%20%3D%20Open).
Follow the [contributing guidelines](#contributing) to get your change committed.

We value all contributions that help to build a vibrant community, not just code.
You can contribute by testing the code, helping verify a release, writing documentation, improving
the web site, or just by answering questions on the list.

After you have made several useful contributions we may invite you to become a [committer](https://community.apache.org/contributors/).
