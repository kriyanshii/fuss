#!/usr/bin/env perl
use strict;
use warnings;
use Fcntl qw(O_RDONLY);
use IO::Handle;

my $root = shift or die "usage: fsync-tree.pl <dir>\n";

my (@files, @dirs);
sub walk {
    my ($p) = @_;
    return if -l $p;
    if (-d $p) {
        push @dirs, $p;
        opendir(my $d, $p) or die "opendir $p: $!\n";
        my @entries = grep { $_ ne '.' && $_ ne '..' } readdir($d);
        closedir($d);
        for my $e (@entries) {
            walk("$p/$e");
        }
    } elsif (-f $p) {
        push @files, $p;
    }
}

walk($root);

for my $f (@files) {
    sysopen(my $fh, $f, O_RDONLY) or die "open file $f: $!\n";
    $fh->sync or die "fsync file $f: $!\n";
    close $fh or die "close file $f: $!\n";
}

# Sync directories deepest-first, ending with $root itself.
@dirs = sort { length($b) <=> length($a) } @dirs;
for my $d (@dirs) {
    sysopen(my $dh, $d, O_RDONLY) or die "open dir $d: $!\n";
    $dh->sync or die "fsync dir $d: $!\n";
    close $dh or die "close dir $d: $!\n";
}
