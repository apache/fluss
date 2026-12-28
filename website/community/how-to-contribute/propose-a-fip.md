---
title: Propose a FIP
sidebar_position: 1.5
---

# Propose a FIP

A **Fluss Improvement Proposal (FIP)** describes a major change to Apache Fluss and records why the community chose a particular design. Anyone can propose a FIP.

## When do I need a FIP?

- **Major features and subsystems** need a FIP. One example is adding support for tiering data to a new table format.
- **Changes to public interfaces** also need a FIP. These include changes to client APIs, the network protocol, log or key-value storage formats, configuration options, metrics, and command-line arguments.

For internal refactoring or a bug fix that restores documented behavior, a [GitHub issue](bug-reports-feature-requests.md) usually suffices. If you're unsure, ask on the [development mailing list](../welcome.mdx#mailing-lists) (`dev@fluss.apache.org`).

## How do I propose a FIP?

1. **Create a draft.** On the [Fluss Improvement Proposals](https://cwiki.apache.org/confluence/display/FLUSS/Fluss+Improvement+Proposals) wiki page, choose **Create** → **FIP-Template** and use the next available FIP number. If you lack edit access, share a view-only Google Doc and use `FIP-XXX` instead.
2. **Write the proposal.** Follow the [FIP template](https://cwiki.apache.org/confluence/spaces/FLUSS/pages/372214319/FIP+Template). Explain the problem, proposed design, compatibility and migration implications, test plan, and alternatives. Link to the related GitHub issue.
3. **Start a discussion.** Email the draft link to `dev@fluss.apache.org` with the subject `[DISCUSS] FIP-<number> <title>`. Address feedback and summarize revisions in the same thread.
4. **Finalize the FIP.** Once open questions are resolved, make sure the final proposal is on the wiki. If you used Google Docs, ask a Fluss committer or PMC member on the mailing list to copy it over and assign a number.
5. **Call a vote.** Start a separate `[VOTE]` thread on the same list. Announce the result there and update the FIP's status on the wiki.

See the [Fluss wiki](https://cwiki.apache.org/confluence/display/FLUSS/Fluss+Improvement+Proposals) for the full process, voting rules, and examples of past proposals.

## How do I get wiki access?

You can read FIPs and join discussions without an account. To edit the wiki, use your existing Apache Confluence account or, if you're an ASF committer, your ASF ID.

To [request a Confluence account](https://selfserve.apache.org/confluence-account.html), select **Fluss**, enter your email address, preferred username, and public name, and describe your proposed FIP.

After you verify your email, a member of the Fluss Project Management Committee (PMC) reviews your request manually. Most requests are approved within 48 working hours. If you need access sooner, you can ask for an update on the [development mailing list](../welcome.mdx#mailing-lists) or [Slack](../welcome.mdx#slack).

If you can sign in but can't create pages, request edit access on `dev@fluss.apache.org`. Include your Confluence username and a link to your issue or discussion.
